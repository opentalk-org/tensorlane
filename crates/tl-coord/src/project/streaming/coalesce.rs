//! Per-root server-side write coalescing for hot `external` tables.
//! Serializes concurrent `append` / `upsert` batches arriving within
//! `coalesce_ms` into a single consolidated Lance block and a single atomic
//! data-only commit so concurrent writers see zero `PlanStale` conflicts.
use super::{StreamingState, compile_at_git_sha};
use crate::project::{Project, edit::resolve_root, inputs, preview};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures_core::Stream;
use std::{
    collections::VecDeque,
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tl_api::{EditAction, EditRequest};
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::{Schema, TargetPort};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{Caller, CommitId, GitRun, Once};
use tl_store::{Edit, EditBatch, Editable, Store, StreamingStore, coalesce_edit_batches};
use tokio::sync::{mpsc, oneshot};

const DEFAULT_COALESCE_MS: u64 = 100;
const COALESCE_QUEUE_CAPACITY: usize = 256;
const MAX_COALESCE_ROWS: usize = 2048;
const MAX_COALESCE_BYTES: usize = 16 << 20;
const IDLE_SHUTDOWN_S: u64 = 30;
const MAX_STALE_RETRIES: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CoalesceKey {
    branch: String,
    path: String,
    name: String,
    action: u8,
}

impl CoalesceKey {
    fn new(branch: String, path: String, name: String, action: EditAction) -> Self {
        let code = match action {
            EditAction::Append => 0,
            EditAction::Upsert => 1,
            EditAction::Delete => 2,
            EditAction::UpsertId => 3,
            EditAction::DeleteId => 4,
        };
        Self { branch, path, name, action: code }
    }
}

#[derive(Clone)]
pub(super) struct CoalescerHandle {
    tx: mpsc::Sender<PendingWrite>,
}

struct PendingWrite {
    batches: Vec<RecordBatch>,
    data_only: bool,
    source: tl_run::Preview,
    once: Option<Once>,
    reply: oneshot::Sender<Result<CommitId>>,
}

struct OnceBatch(Option<Result<RecordBatch>>);
impl Stream for OnceBatch {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take())
    }
}

struct VecStream(VecDeque<Result<EditBatch>>);
impl Stream for VecStream {
    type Item = Result<EditBatch>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.pop_front())
    }
}

async fn collect_batches<B, T>(stream: B) -> Result<Vec<EditBatch>>
where
    B: Stream<Item = Result<T>> + Send,
    T: Into<EditBatch> + Send,
{
    let mut pinned = std::pin::pin!(stream);
    let mut out = Vec::new();
    while let Some(item) = std::future::poll_fn(|cx| pinned.as_mut().poll_next(cx)).await {
        out.push(item?.into());
    }
    Ok(out)
}

struct WorkerCtx<S> {
    store: Store<S>,
    streaming: StreamingState,
    directory: PathBuf,
    storage: PathBuf,
    branch: String,
    target: TargetPort,
    schema: Schema,
    action: EditAction,
    window_ms: u64,
}

impl<S> Project<S>
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    /// Coalesce concurrent `append` / `upsert` requests on the same
    /// `(branch, table)` within `request.coalesce_ms` into one consolidated
    /// `stage_edit` + data-only commit.
    pub async fn edit_coalesced<B, T: Into<EditBatch> + Send>(
        &self,
        caller: &Caller,
        request: EditRequest,
        rows: impl FnOnce(SchemaRef) -> B + Send,
    ) -> Result<CommitId>
    where
        B: Stream<Item = Result<T>> + Send,
    {
        self.known(caller)?;
        if !matches!(request.action, EditAction::Append | EditAction::Upsert) {
            return Err(invalid("write coalescing supports append and upsert actions"));
        }
        let window_ms = request.coalesce_ms.unwrap_or(DEFAULT_COALESCE_MS);
        let (branch, target, schema, arrow_schema) = self.bind_coalesce_target(&request).await?;
        caller.scope.branch(&branch)?;
        if request.action == EditAction::Upsert && !schema.iter().any(|f| f.key) {
            return Err(invalid("upsert requires a primary key"));
        }
        let raw_batches = collect_batches(rows(arrow_schema)).await?;
        if raw_batches.is_empty() {
            return Err(invalid("empty edit"));
        }
        if raw_batches.iter().any(|b| !b.files.is_empty()) {
            let mut direct_req = request;
            direct_req.coalesce_ms = None;
            return self
                .edit_direct(caller, direct_req, |_| VecStream(raw_batches.into_iter().map(Ok).collect()))
                .await;
        }
        let batches: Vec<RecordBatch> = raw_batches.into_iter().map(|b| b.rows).collect();
        let key =
            CoalesceKey::new(branch.clone(), request.path.clone(), request.name.clone(), request.action);
        let (reply_tx, reply_rx) = oneshot::channel();
        let mut pending = Some(PendingWrite {
            batches,
            data_only: request.data_only,
            source: request.source,
            once: caller.once.clone(),
            reply: reply_tx,
        });
        for _ in 0..3 {
            let handle = self.get_or_spawn_coalescer(
                key.clone(),
                branch.clone(),
                target.clone(),
                schema.clone(),
                request.action,
                window_ms,
            );
            match handle.tx.send(pending.take().unwrap()).await {
                Ok(()) => break,
                Err(mpsc::error::SendError(returned)) => {
                    pending = Some(returned);
                    if let Ok(mut map) = self.streaming.coalescers.lock() {
                        map.remove(&key);
                    }
                }
            }
        }
        if pending.is_some() {
            return Err(runtime("write coalescer unavailable"));
        }
        reply_rx.await.map_err(|_| runtime("write coalescer closed before commit"))?
    }

    async fn bind_coalesce_target(
        &self,
        request: &EditRequest,
    ) -> Result<(String, TargetPort, Schema, SchemaRef)> {
        let store = self.store.clone();
        let streaming = self.streaming.clone();
        let directory = self.repository.clone();
        let storage = self.store_directory.clone();
        let syntax = self.syntax.clone();
        let req = request.clone();
        tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&directory)?;
            let branch = match req.branch.clone().or_else(|| req.local_branch.clone()) {
                Some(b) => b,
                None => {
                    let source = repo.at_preview(&req.source)?;
                    tl_lang::project_manifest(&source, req.user_branch.as_deref())?.project.branch
                }
            };
            if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
                return Err(invalid("expected a valid data branch"));
            }
            let snapshot = store.history().read_branch(&branch)?;
            let base = snapshot.base();
            inputs::authorize(base)?;
            let parent_sha = &base.manifest.git.git_sha;
            let (target, schema) = if req.data_only && base.destination.is_some() && !parent_sha.is_empty() {
                let (compiled, cfg, _) = compile_at_git_sha(&streaming, &directory, parent_sha, &syntax)?;
                if repo.bare() && cfg.project.protected(&branch) {
                    return Err(Error::PermissionDenied("edit requires an unprotected branch".into()));
                }
                resolve_root(compiled.as_ref().clone(), &req.path, &req.name)?
            } else {
                let source = repo.assign_edit(&storage, &req.source)?;
                let cfg = tl_lang::project_manifest(&source, req.user_branch.as_deref())?;
                if repo.bare() && cfg.project.protected(&branch) {
                    return Err(Error::PermissionDenied("edit requires an unprotected branch".into()));
                }
                let proposal = preview::compile(&repo, source, &cfg, req.locked, Some(syntax), &Map::new())?;
                resolve_root(proposal.current, &req.path, &req.name)?
            };
            let arrow_schema = tl_sql::arrow_schema(&schema)?;
            Ok((branch, target, schema, arrow_schema))
        })
        .await
        .map_err(|_| runtime("coalesce binding task failed"))?
    }

    fn get_or_spawn_coalescer(
        &self,
        key: CoalesceKey,
        branch: String,
        target: TargetPort,
        schema: Schema,
        action: EditAction,
        window_ms: u64,
    ) -> CoalescerHandle {
        let mut map = self.streaming.coalescers.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = map.get(&key)
            && !existing.tx.is_closed()
        {
            return existing.clone();
        }
        let (tx, rx) = mpsc::channel(COALESCE_QUEUE_CAPACITY);
        let handle = CoalescerHandle { tx };
        map.insert(key.clone(), handle.clone());
        drop(map);
        let ctx = WorkerCtx {
            store: self.store.clone(),
            streaming: self.streaming.clone(),
            directory: self.repository.clone(),
            storage: self.store_directory.clone(),
            branch,
            target,
            schema,
            action,
            window_ms,
        };
        tokio::spawn(run_coalescer(key, rx, ctx));
        handle
    }
}

async fn run_coalescer<S>(key: CoalesceKey, mut rx: mpsc::Receiver<PendingWrite>, ctx: WorkerCtx<S>)
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    loop {
        let first = match tokio::time::timeout(Duration::from_secs(IDLE_SHUTDOWN_S), rx.recv()).await {
            Ok(Some(item)) => item,
            Ok(None) | Err(_) => {
                if let Ok(mut map) = ctx.streaming.coalescers.lock() {
                    map.remove(&key);
                }
                return;
            }
        };
        let mut group = vec![first];
        let mut rows: usize = group[0].batches.iter().map(RecordBatch::num_rows).sum();
        let mut bytes: usize = group[0].batches.iter().map(tl_pack::visible_bytes).sum();
        if ctx.window_ms > 0 && rows < MAX_COALESCE_ROWS && bytes < MAX_COALESCE_BYTES {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(ctx.window_ms);
            while rows < MAX_COALESCE_ROWS && bytes < MAX_COALESCE_BYTES {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some(next)) => {
                        rows += next.batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                        bytes += next.batches.iter().map(tl_pack::visible_bytes).sum::<usize>();
                        group.push(next);
                    }
                    Ok(None) | Err(_) => break,
                }
            }
        }
        while rows < MAX_COALESCE_ROWS && bytes < MAX_COALESCE_BYTES {
            match rx.try_recv() {
                Ok(next) => {
                    rows += next.batches.iter().map(RecordBatch::num_rows).sum::<usize>();
                    bytes += next.batches.iter().map(tl_pack::visible_bytes).sum::<usize>();
                    group.push(next);
                }
                Err(_) => break,
            }
        }
        let answers = group
            .iter()
            .filter_map(|w| Some((w.once.clone()?, w.batches.iter().map(|b| b.num_rows() as u64).sum())))
            .collect::<Vec<_>>();
        let all_batches: Vec<RecordBatch> =
            group.iter_mut().flat_map(|w| std::mem::take(&mut w.batches)).collect();
        let data_only = group.iter().all(|w| w.data_only);
        let source_preview = group[0].source.clone();
        let outcome = flush_group(&ctx, all_batches, &answers, data_only, source_preview).await;
        for waiter in group {
            let _ = waiter.reply.send(outcome.clone());
        }
    }
}

async fn flush_group<S>(
    ctx: &WorkerCtx<S>,
    batches: Vec<RecordBatch>,
    answers: &[(Once, u64)],
    data_only: bool,
    source_preview: tl_run::Preview,
) -> Result<CommitId>
where
    Store<S>: Editable + StreamingStore + ArtifactReader + Clone + Send + 'static,
{
    let consolidated = coalesce_edit_batches(&ctx.schema, batches, ctx.action == EditAction::Upsert)?;
    let mut last_err = Error::PlanStale;
    for _ in 0..MAX_STALE_RETRIES {
        let snapshot = ctx.store.history().read_branch(&ctx.branch)?;
        let base = snapshot.base();
        let head = base.head(ctx.branch.clone());
        let parent_id = base.destination.clone();
        let parent_sha = base.manifest.git.git_sha.clone();
        let change = match ctx.action {
            EditAction::Append => Edit::Append(OnceBatch(Some(Ok(consolidated.clone())))),
            EditAction::Upsert => Edit::Upsert(OnceBatch(Some(Ok(consolidated.clone())))),
            _ => return Err(invalid("unsupported coalesced edit action")),
        };
        let mut staged =
            match ctx.store.stage_edit(head, ctx.target.clone(), ctx.schema.clone(), change).await {
                Ok(s) => s,
                Err(Error::PlanStale) => continue,
                Err(e) => return Err(e),
            };
        staged.answers = answers.to_vec();
        let publish_res = if let Some(parent) = parent_id.filter(|_| data_only && !parent_sha.is_empty()) {
            ctx.store.publish_edit_reusing_parent(staged, &parent)
        } else {
            let store_c = ctx.store.clone();
            let dir = ctx.directory.clone();
            let stg = ctx.storage.clone();
            let preview = source_preview.clone();
            tokio::task::spawn_blocking(move || {
                let repo = GitRepository::open(&dir)?;
                let assigned = repo.assign_edit(&stg, &preview)?;
                let captured = repo.capture_edit(&assigned)?;
                let git = GitRun {
                    git_sha: captured.revision.as_str().into(),
                    base_git_sha: captured.base.map(|sha| sha.as_str().into()),
                    dirty_worktree: captured.dirty,
                    ..Default::default()
                };
                if repo.bare() {
                    store_c.admin().archive_edit(&git, || {
                        repo.pack_source(&tl_run::Preview::Commit(captured.revision))
                    })?;
                }
                store_c.publish_edit(staged, git)
            })
            .await
            .map_err(|_| runtime("coalesced edit publication task failed"))?
        };
        drop(snapshot);
        match publish_res {
            Ok(commit_id) => {
                ctx.streaming.notify_head(&ctx.branch, commit_id.clone());
                return Ok(commit_id);
            }
            Err(Error::PlanStale) => last_err = Error::PlanStale,
            Err(e) => return Err(e),
        }
    }
    Err(last_err)
}
