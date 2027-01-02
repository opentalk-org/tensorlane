//! A project on `tl-server`.
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream, stream::BoxStream};
use serde_json::Value;
use tl_api::{
    BranchChange, BranchHead, Change, CommitDelta, EditAction, FailurePage, Gc, HistoryEntry, Inspection,
    PlanSummary, ProjectSchema, Query, Reply, Resources, RunInfo, Secrets, SnapshotTables, TagChange,
    TagPage, Target, Tokens,
};
use tl_client::{Kind, Launch, Migrated, Nested, Project, Shared, Transfer, Transferred, Type};
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::RemoteStore;
use tl_run::{CommitId, GcPolicy, Preview};

use super::{
    Again, Code, INSPECTED_BYTES, INSPECTED_ROWS, Inspected, Order, Peer, Place, Revised, Share, Wanted,
    code, sources, too_large,
};
use crate::{auth::Endpoint, hosted, settings::Branch, source::blocking};

pub(crate) struct Remote {
    /// On the selected branch.
    project: Project,
    /// On no branch, for runs whose branch the server decides.
    base: Project,
    branch: Branch,
    endpoint: Endpoint,
    /// Of the project.
    name: String,
}

/// What a client reports, as every command reports it.
pub(crate) fn fault(error: tl_client::Error) -> Error {
    let message = error.message;
    match error.kind {
        Kind::Definition => Error::Definition(message),
        Kind::Schema => Error::Schema(message),
        Kind::Planning => Error::Planning(message),
        Kind::PermissionDenied => Error::PermissionDenied(message),
        Kind::NotFound => Error::NotFound(message),
        Kind::PlanStale => Error::PlanStale,
        Kind::VersionGone => Error::VersionGone(message),
        Kind::RateLimited => Error::RateLimited(error.retry_after_ms.unwrap_or_default()),
        Kind::Execution | Kind::Actor | Kind::ConnectionLost => Error::Runtime(message),
    }
}

/// The rest of `packed` lives in `hosted::packed`.
impl Remote {
    pub async fn open(endpoint: &Endpoint, project: &str, branch: Branch) -> Result<Self> {
        let base = endpoint.open(project).await?;
        let (endpoint, name) = (endpoint.clone(), project.to_owned());
        Ok(Self { project: base.on(branch.or(None)), base, branch, endpoint, name })
    }

    /// Describe a run to the server, which has the source of this checkout by then.
    async fn launch(&self, order: Order) -> Result<Launch> {
        if let Some(snapshot) = order.snapshot.clone() {
            let source = Preview::Commit(snapshot.sha.clone());
            if self.base.stage_source(source.clone(), None).await.map_err(fault)? {
                let (of, target) = (source.clone(), order.target.clone());
                let pack = blocking(move || hosted::packed(&snapshot, &of, &target)).await?;
                if self.base.stage_source(source, Some(pack)).await.map_err(fault)? {
                    return Err(runtime("the server did not keep the source that it asked for"));
                }
            }
        }
        // The server knows the branch of its presets, and what it uses without any.
        let branch = match &order.target {
            Target::Preset(_) => self.branch.named.clone(),
            Target::File { .. } => self.branch.named.clone().or_else(|| self.branch.configured.clone()),
        };
        let mut launch = self.base.run_target(order.target).message(order.message);
        if let Some(branch) = branch {
            launch = launch.branch(branch);
        }
        if let Some(snapshot) = order.snapshot {
            launch = launch.commit(snapshot.sha.as_str());
        }
        if let Some(cache) = order.cache {
            launch = launch.cache(cache);
        }
        if let Some(from) = order.from {
            launch = launch.from(from);
        }
        if let Some(rows) = order.try_rows {
            launch = launch.try_rows(rows);
        }
        if let Some(hash) = order.expected_plan_hash {
            launch = launch.expect_hash(hash);
        }
        Ok(if order.locked { launch.locked() } else { launch })
    }

    /// The last state of a run that has started.
    async fn end(&self, info: RunInfo) -> Result<RunInfo> {
        self.states(&info).try_fold(info, |_, info| async { Ok(info) }).await
    }

    async fn find(&self, run: Option<&str>) -> Result<tl_client::Run> {
        let runs = self.project.runs();
        match run {
            Some(run) => runs.get(run).await,
            None => runs.latest().await,
        }
        .map_err(fault)
    }
}

/// The rest of a stream that a closure asks for.
fn unfold<T, S, F>(first: S, next: impl Fn(S) -> F + Send + Clone + 'static) -> BoxStream<'static, Result<T>>
where
    T: Send + 'static,
    S: Send + 'static,
    F: Future<Output = (Option<tl_client::Result<T>>, S)> + Send + 'static,
{
    let step = move |rest: S| {
        let asked = next(rest);
        async move {
            let (item, rest) = asked.await;
            item.map(|item| (item.map_err(fault), rest))
        }
    };
    stream::unfold(first, step).boxed()
}

#[async_trait]
impl Place for Remote {
    async fn plan(&self, order: Order) -> Result<PlanSummary> {
        self.launch(order).await?.show().await.map_err(fault)
    }

    async fn run(&self, order: Order, detach: bool) -> Result<RunInfo> {
        let info = self.launch(order).await?.start().await.map_err(fault)?.info;
        if detach { Ok(info) } else { self.end(info).await }
    }

    async fn follow(&self, order: Order, debounce: Duration) -> Result<RunInfo> {
        Ok(self.launch(order).await?.follow(debounce, None).await.map_err(fault)?.info)
    }

    async fn retry(&self, again: Again) -> Result<RunInfo> {
        let Again { run, only_errors, filter, workers } = again;
        let runs = self.project.runs();
        let retried = runs.retry(run.as_deref(), only_errors, filter.as_deref(), workers);
        self.end(retried.await.map_err(fault)?.info).await
    }

    async fn cancel(&self, run: &str) -> Result<bool> {
        self.project.runs().cancel(run).await.map_err(fault)
    }

    async fn run_info(&self, run: Option<&str>) -> Result<RunInfo> {
        Ok(self.find(run).await?.info)
    }

    async fn source(&self, run: &str, wanted: Wanted) -> Result<Value> {
        sources::remote(&self.project, self.find(Some(run)).await?.info, wanted).await
    }

    async fn version(&self, reference: &str) -> Result<Revised> {
        let newest = self.log(Some(reference), 1).await?.into_iter().next();
        let newest = newest.ok_or_else(|| Error::NotFound(format!("{reference} has no version")))?;
        Ok(Revised { commit: Some(newest.commit), run_id: newest.run_id, git_sha: newest.git_sha })
    }

    async fn code(&self, of: &Revised, name: &str, wanted: code::Wanted<'_>) -> Result<Option<Code>> {
        let Endpoint { url, token, ca, .. } = &self.endpoint;
        let packed = async {
            let token = token.as_deref().unwrap_or_default();
            let store = RemoteStore::on_server(url, &self.name, token, ca.as_deref()).await?;
            code::archived((&*store.refs, &*store.objects), of).await
        };
        match packed.await {
            // The token sees only some of the data, or the server does not hand out objects or has its refs in
            // PostgreSQL. A store that is damaged says something else.
            Err(why @ (Error::PermissionDenied(_) | Error::NotFound(_))) => {
                code::served(&self.project, of, name, wanted, why).await.map(Some)
            }
            found => found,
        }
    }

    async fn settled(&self, run: Option<&str>, limit: Duration) -> Result<RunInfo> {
        Ok(self.project.runs().wait(run, Some(limit)).await.map_err(fault)?.info)
    }

    fn states(&self, info: &RunInfo) -> BoxStream<'static, Result<RunInfo>> {
        if info.progress.state.terminal() {
            return stream::empty().boxed();
        }
        let known = info.progress.sequence;
        let events = self.project.runs().of(info.clone()).watch();
        unfold(events, |mut events| async { (events.next().await, events) })
            .try_filter(move |info| std::future::ready(info.progress.sequence > known))
            .boxed()
    }

    async fn failures(&self, prefix: &str, after: Option<(String, String)>) -> Result<FailurePage> {
        self.project.runs().failures(prefix, after).await.map_err(fault)
    }

    async fn sql(&self, query: Query, at: Option<&str>) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut sql = self.project.sql(query.statement);
        if let Some(at) = at {
            sql = sql.at(at);
        }
        for value in query.parameters.positional {
            sql = sql.bind(value);
        }
        for (name, value) in query.parameters.named {
            sql = sql.set(&name, value);
        }
        let batches = sql.arrow().await.map_err(fault)?;
        Ok(unfold(batches, |mut batches| async { (batches.next().await, batches) }))
    }

    async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected> {
        let mut found = self.project.inspect(statement, read).rows::<Value>().await.map_err(fault)?;
        let ty = |ty: &Type| match ty {
            Type::Plain(name) => name.clone(),
            Type::Nested(Nested::List(_)) => "List".into(),
            Type::Nested(Nested::Struct(_)) => "Struct".into(),
            Type::Other(other) => other.to_string(),
        };
        let columns = found.columns().iter().map(|column| (column.name.clone(), ty(&column.of))).collect();
        let snapshot = found.snapshot.take().ok_or_else(|| runtime("the server named no version"))?;
        let (mut rows, mut bytes) = (Vec::new(), 0);
        while let Some(row) = found.next().await.transpose().map_err(fault)? {
            bytes += row.to_string().len();
            if rows.len() == INSPECTED_ROWS || bytes > INSPECTED_BYTES {
                return Err(too_large());
            }
            rows.push(row);
        }
        Ok(Inspected { snapshot, columns, rows })
    }

    async fn tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables> {
        self.project.snapshot_tables(commit, after).await.map_err(fault)
    }

    async fn edit(&self, table: &str, action: EditAction, rows: Vec<Value>) -> Result<CommitId> {
        let edited = self.project.table(table).edit(action, &rows, None).await;
        Ok(edited.map_err(fault)?.commit)
    }

    async fn schema(&self, commit: Option<String>) -> Result<ProjectSchema> {
        self.project.schema(commit.as_deref()).await.map_err(fault)
    }

    async fn deltas(
        &self,
        table: &str,
        since: Option<String>,
    ) -> Result<BoxStream<'static, Result<CommitDelta>>> {
        let events = self.project.table(table).watch(since).await.map_err(fault)?;
        Ok(unfold(events, |mut events| async { (events.next().await, events) }))
    }

    async fn log(&self, from: Option<&str>, limit: u32) -> Result<Vec<HistoryEntry>> {
        self.project.log(from, limit).await.map_err(fault)
    }

    async fn diff(&self, before: &str, after: &str) -> Result<Vec<Change>> {
        self.project.diff(before, after).await.map_err(fault)
    }

    async fn branches(&self) -> Result<Vec<BranchHead>> {
        self.project.branches().await.map_err(fault)
    }

    async fn change_branch(&self, name: &str, change: BranchChange) -> Result<Option<CommitId>> {
        let branch = self.project.branch(name);
        match change {
            BranchChange::Delete => branch.delete().await.map(|()| None),
            BranchChange::Reset(to) => branch.reset(&to).await,
            BranchChange::FastForward(to) => branch.fast_forward(&to).await,
        }
        .map_err(fault)
    }

    async fn tags(&self, after: Option<(String, String)>) -> Result<TagPage> {
        self.project.tags(after).await.map_err(fault)
    }

    async fn tag(&self, name: &str, run: Option<&str>) -> Result<()> {
        self.project.tag(name, &self.find(run).await?).await.map_err(fault)
    }

    async fn untag(&self, name: &str) -> Result<()> {
        self.project.untag(name).await.map_err(fault)
    }

    async fn change_tag(&self, name: &str, commit: &str, change: TagChange) -> Result<()> {
        self.project.change_tag(name, commit, change).await.map_err(fault)
    }

    async fn pins(&self) -> Result<Vec<Change>> {
        self.project.pins().await.map_err(fault)
    }

    async fn pin(&self, target: &str, at: Option<&str>) -> Result<Vec<Change>> {
        self.project.pin(target, Some(at.unwrap_or(&self.branch.or(None)))).await.map_err(fault)
    }

    async fn unpin(&self, id: &str) -> Result<()> {
        self.project.unpin(id).await.map_err(fault)
    }

    async fn share(&self, share: Share) -> Result<Shared> {
        let Share { table, at, columns, filter } = share;
        self.project.share(&table, Some(&at), &columns, filter.as_deref()).await.map_err(fault)
    }

    async fn revoke_share(&self, id: &str) -> Result<bool> {
        self.project.revoke_share(id).await.map_err(fault)
    }

    async fn transfer(
        &self,
        transfer: Transfer,
        peer: &Peer,
        branch: &str,
        slice: Option<&str>,
        tables: &[String],
    ) -> Result<Transferred> {
        self.project.transfer(transfer, &peer.name, &peer.url, branch, slice, tables).await.map_err(fault)
    }

    async fn migrate_refs(&self, to: &str) -> Result<Migrated> {
        self.project.migrate_refs(to).await.map_err(fault)
    }

    async fn gc(&self, gc: Gc) -> Result<Vec<Change>> {
        Ok(self.project.storage().collect(gc).await.map_err(fault)?.into_iter().collect())
    }

    async fn policy(&self) -> Result<Vec<Change>> {
        self.project.storage().policy().await.map_err(fault)
    }

    async fn set_policy(&self, policy: &GcPolicy) -> Result<Vec<Change>> {
        let text = serde_json::to_string(policy).map_err(runtime)?;
        self.project.storage().set_policy(&text).await.map_err(fault)
    }

    async fn resources(&self) -> Result<Resources> {
        self.project.doctor().await.map_err(fault)
    }

    async fn secrets(&self, request: Secrets) -> Result<Option<Vec<String>>> {
        let secrets = self.project.secrets();
        match request {
            Secrets::List => return secrets.list().await.map(Some).map_err(fault),
            Secrets::Set { name, value } => secrets.set(&name, &value).await.map_err(fault)?,
            Secrets::Remove { name } => secrets.remove(&name).await.map_err(fault)?,
            Secrets::Get { .. } => return Err(invalid("no command prints a secret")),
        }
        Ok(None)
    }

    /// A server opens its secrets only for the runs that use them.
    async fn sealed(&self) -> Result<Option<(usize, usize)>> {
        Ok(None)
    }

    async fn tokens(&self, request: Tokens) -> Result<Reply> {
        let tokens = self.project.tokens();
        Ok(match request {
            Tokens::List => Reply::Tokens(tokens.list().await.map_err(fault)?),
            Tokens::Create { name, preset, access } => {
                let created = tokens.create(&name, preset.as_deref(), *access).await;
                let (token, secret) = created.map_err(fault)?;
                Reply::Token { token: Box::new(token), secret }
            }
            Tokens::Revoke { token } => {
                tokens.revoke(&token).await.map_err(fault)?;
                Reply::Done
            }
        })
    }
}
