//! A project of this machine: its engine runs in this process, and nothing is serialized on the way.
use std::{sync::Arc, time::Duration};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures_util::{StreamExt, TryStreamExt, stream::BoxStream};
use serde_json::Value;
use tl_api::{
    BranchChange, BranchHead, Change, CommitDelta, EditAction, FailurePage, Gc, HistoryEntry, Inspection,
    PlanSummary, ProjectSchema, Query, Reply, Resources, RunInfo, RunState, Secrets, SnapshotTables,
    TagChange, TagPage, Tokens,
};
use tl_client::{Migrated, Shared, Transfer, Transferred};
use tl_core::{Error, Result, invalid};
use tl_engine::{PinKind, PinRef, RefsBackend, ShareRequest, TableDiff, TransferOutcome, TransferRequest};
use tl_run::{Caller, CommitId, GcPolicy};
use tl_types::GcMode;
use tokio::time::timeout_at;

use super::{Again, Inspected, Order, Peer, Place, Share, Wanted, sources};
use crate::{
    LocalHost, Opened,
    host::LocalProject,
    settings::Branch,
    source::{self, Frozen, blocking},
};

mod feed;
mod follow;
mod inspect;
mod methods;
mod runs;
mod schema;
mod secrets;
mod stop;

/// Pauses between two looks at what another process may change.
const PAUSES: (Duration, Duration) = (Duration::from_millis(50), Duration::from_secs(2));
/// Tags of one page.
const TAGS: usize = 1000;
/// Failed operations of one page.
const FAILURES: usize = 100;

#[derive(Clone)]
pub(crate) struct Local {
    host: Arc<dyn LocalHost>,
    project: LocalProject,
    branch: Branch,
    opened: Opened,
    /// This account, which may do everything with its own store.
    caller: Caller,
}

impl Local {
    pub async fn open(host: Arc<dyn LocalHost>, project: LocalProject, branch: Branch) -> Result<Self> {
        let opened = host.open(&project).await?;
        let caller = Caller::unlimited("local", opened.store.clone());
        Ok(Self { host, project, branch, opened, caller })
    }

    fn at(&self) -> String {
        self.branch.or(None)
    }
}

/// What a run made. The engine decides whether a partial result may have a name.
fn result(info: &RunInfo) -> Result<&CommitId> {
    match &info.progress.state {
        RunState::Succeeded(commit) | RunState::Partial(commit) => Ok(commit),
        _ => Err(invalid(format!("run {} has no result to tag", info.progress.run))),
    }
}

fn pinned((id, pin): (String, PinRef)) -> Change {
    let kind = match pin.kind {
        PinKind::Commit => "commit",
        PinKind::Table => "table",
        PinKind::Column => "column",
    };
    Change::Pin {
        kind: kind.into(),
        id,
        path: pin.label.unwrap_or_default(),
        canonical_path: None,
        column: None,
        port: None,
        commit: pin.commit,
        lineage: pin.lineage_hash,
        snapshot: pin.snapshot_hash,
    }
}

#[async_trait]
impl Place for Local {
    async fn plan(&self, order: Order) -> Result<PlanSummary> {
        Self::plan(self, order).await
    }

    async fn run(&self, order: Order, detach: bool) -> Result<RunInfo> {
        Self::run(self, order, detach).await
    }

    async fn follow(&self, order: Order, debounce: Duration) -> Result<RunInfo> {
        Self::follow(self, order, debounce).await
    }

    async fn retry(&self, again: Again) -> Result<RunInfo> {
        Self::retry(self, again).await
    }

    async fn cancel(&self, run: &str) -> Result<bool> {
        self.engine().cancel(&self.caller, run).await
    }

    async fn run_info(&self, run: Option<&str>) -> Result<RunInfo> {
        Self::run_info(self, &self.at(), run).await
    }

    async fn source(&self, run: &str, wanted: Wanted) -> Result<Value> {
        let info = Self::run_info(self, &self.at(), Some(run)).await?;
        let root = self.project.root.clone();
        blocking(move || sources::local(&root, info, wanted)).await
    }

    async fn settled(&self, run: Option<&str>, limit: Duration) -> Result<RunInfo> {
        let until = tokio::time::Instant::now() + limit;
        let mut last = Self::run_info(self, &self.at(), run).await?;
        let mut states = Self::states(self, &last);
        while let Ok(next) = timeout_at(until, states.try_next()).await {
            match next? {
                Some(info) => last = info,
                None => break,
            }
        }
        Ok(last)
    }

    fn states(&self, info: &RunInfo) -> BoxStream<'static, Result<RunInfo>> {
        Self::states(self, info)
    }

    async fn failures(&self, prefix: &str, after: Option<(String, String)>) -> Result<FailurePage> {
        self.engine().failures(&self.caller, &self.at(), prefix, after.as_ref(), FAILURES).await
    }

    async fn sql(&self, query: Query, at: Option<&str>) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let branch = self.at();
        Ok(self.engine().sql(&self.caller, at.unwrap_or(&branch), &query).await?.boxed())
    }

    async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected> {
        Self::inspect(self, statement, read).await
    }

    async fn tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables> {
        Self::tables(self, commit, after).await
    }

    async fn edit(&self, table: &str, action: EditAction, rows: Vec<Value>) -> Result<CommitId> {
        let (root, name) = (self.project.root.clone(), table.to_owned());
        let decoded = blocking(move || {
            let frozen = Frozen::checkout(&root, false)?;
            let source = frozen.editable(&name)?;
            let ops = source::decode(&source.schema, action, &rows)?;
            Ok((source, ops))
        });
        let (source, ops) = decoded.await?;
        self.engine().edit(&self.caller, &self.at(), &source, &ops).await
    }

    async fn schema(&self, commit: Option<String>) -> Result<ProjectSchema> {
        Self::schema(self, commit).await
    }

    async fn deltas(
        &self,
        table: &str,
        since: Option<String>,
    ) -> Result<BoxStream<'static, Result<CommitDelta>>> {
        Self::deltas(self, table, since).await
    }

    async fn log(&self, from: Option<&str>, limit: u32) -> Result<Vec<HistoryEntry>> {
        let branch = self.at();
        self.engine().log(&self.caller, from.unwrap_or(&branch), limit as usize).await
    }

    async fn diff(&self, before: &str, after: &str) -> Result<Vec<Change>> {
        let changed = |table: TableDiff| Change::Output {
            lineage: table.target.node.0,
            port: table.target.port.unwrap_or(table.name),
            block: None,
            before: table.before,
            after: table.after,
        };
        let tables = self.engine().diff(&self.caller, before, after).await?;
        Ok(tables.into_iter().map(changed).collect())
    }

    async fn branches(&self) -> Result<Vec<BranchHead>> {
        self.engine().branches(&self.caller).await
    }

    async fn change_branch(&self, name: &str, change: BranchChange) -> Result<Option<CommitId>> {
        self.engine().change_branch(&self.caller, name, &change).await
    }

    async fn tags(&self, after: Option<(String, String)>) -> Result<TagPage> {
        let after = after.as_ref().map(|(_, name)| name.as_str());
        self.engine().tags(&self.caller, after, TAGS).await
    }

    async fn tag(&self, name: &str, run: Option<&str>) -> Result<()> {
        let info = Self::run_info(self, &self.at(), run).await?;
        let commit = result(&info)?;
        self.change_tag(name, commit, TagChange::Create { run: info.progress.run.clone() }).await
    }

    async fn untag(&self, name: &str) -> Result<()> {
        let mut after = None;
        loop {
            let page = self.tags(after).await?;
            let last = page.entries.last().map(|tag| (page.version.clone(), tag.name.clone()));
            if let Some(tag) = page.entries.into_iter().find(|tag| tag.name == name) {
                let change = TagChange::Remove { version: page.version };
                return self.change_tag(name, &tag.commit, change).await;
            }
            after = Some(last.ok_or_else(|| Error::NotFound(format!("no tag {name}")))?);
        }
    }

    async fn change_tag(&self, name: &str, commit: &str, change: TagChange) -> Result<()> {
        self.engine().change_tag(&self.caller, name, &commit.into(), &change).await
    }

    async fn pins(&self) -> Result<Vec<Change>> {
        Ok(self.engine().pins(&self.caller).await?.into_iter().map(pinned).collect())
    }

    async fn pin(&self, target: &str, at: Option<&str>) -> Result<Vec<Change>> {
        let (engine, branch) = (self.engine(), self.at());
        let pin = match target.contains(".tlane:") {
            true => engine.pin(&self.caller, at.unwrap_or(&branch), Some(target)).await?,
            false => engine.pin(&self.caller, target, None).await?,
        };
        Ok(vec![pinned(pin)])
    }

    async fn unpin(&self, id: &str) -> Result<()> {
        match self.engine().unpin(&self.caller, id).await? {
            true => Ok(()),
            false => Err(Error::NotFound(format!("no pin {id}"))),
        }
    }

    async fn share(&self, share: Share) -> Result<Shared> {
        let request = ShareRequest {
            // Whoever knows it may read the share, so nobody may guess it.
            share_id: uuid::Uuid::new_v4().simple().to_string(),
            reference: share.at,
            table: share.table,
            columns: share.columns,
            filter_sql: share.filter,
        };
        let made = self.engine().share(&self.caller, request).await?;
        Ok(Shared {
            share_id: made.share_id,
            source_commit: made.source_commit,
            share_commit: made.share_commit,
            columns: made.columns,
            filter_sql: made.filter_sql,
            created_ms: made.created_ms,
        })
    }

    async fn revoke_share(&self, id: &str) -> Result<bool> {
        self.engine().revoke_share(&self.caller, id).await
    }

    async fn transfer(
        &self,
        transfer: Transfer,
        peer: &Peer,
        branch: &str,
        slice: Option<&str>,
    ) -> Result<Transferred> {
        let request = TransferRequest {
            remote: peer.name.clone(),
            remote_url: peer.url.clone(),
            branch: branch.to_owned(),
            slice_sql: slice.map(str::to_owned),
        };
        let engine = self.engine();
        let moved = match transfer {
            Transfer::Fetch => engine.fetch(&self.caller, request).await?,
            Transfer::Pull => engine.pull(&self.caller, request).await?,
            Transfer::Push => engine.push(&self.caller, request).await?,
        };
        let TransferOutcome { origin, commit, git, objects_copied } = moved;
        Ok(Transferred { origin, commit, git, objects_copied })
    }

    async fn migrate_refs(&self, to: &str) -> Result<Migrated> {
        let backend = if to == "postgres" { RefsBackend::Postgres } else { RefsBackend::Object };
        let name = |backend| if backend == RefsBackend::Postgres { "postgres" } else { "object" }.to_owned();
        let moved = self.engine().migrate_refs(&self.caller, backend).await?;
        Ok(Migrated {
            from: name(moved.from),
            to: name(moved.to),
            refs_copied: moved.refs_copied,
            commits_mirrored: moved.commits_mirrored,
        })
    }

    async fn gc(&self, gc: Gc) -> Result<Vec<Change>> {
        let (engine, policy) = (self.engine(), &self.opened.retention);
        let stamp = engine.gc_stamp(&self.caller).await?;
        if let Some(table) = gc.drop {
            let left = engine.withdraw(&self.caller, &gc.branch, &table, gc.dry_run, policy).await?.candidate;
            return Ok(vec![Change::Collection {
                dry_run: gc.dry_run,
                target: Some(table),
                protected: left.protected,
                retired_bytes: if gc.dry_run { 0 } else { left.bytes },
                expired_failures: 0,
                reclaimable_bytes: left.bytes,
                deleted_bytes: 0,
                selected: 1,
                selected_bytes: left.bytes,
                stamp,
            }]);
        }
        let done = engine.gc(&self.caller, GcMode::Manual, gc.dry_run, policy).await?;
        let bytes = |when: bool| if when { done.deleted_bytes } else { 0 };
        let mut changes = vec![Change::Collection {
            dry_run: gc.dry_run,
            target: None,
            protected: false,
            retired_bytes: 0,
            expired_failures: 0,
            reclaimable_bytes: bytes(gc.dry_run),
            deleted_bytes: bytes(!gc.dry_run),
            selected: done.deleted_objects,
            selected_bytes: done.deleted_bytes,
            stamp,
        }];
        if gc.dry_run && !gc.brief {
            let left = engine.leftovers(&self.caller, &gc.branch, policy).await?.into_iter();
            changes.extend(left.map(|left| Change::candidate(left, policy, done.server_time_ms)));
        }
        Ok(changes)
    }

    async fn policy(&self) -> Result<Vec<Change>> {
        Ok(vec![Change::Policy(self.opened.retention.clone())])
    }

    async fn set_policy(&self, policy: &GcPolicy) -> Result<Vec<Change>> {
        self.host.set_retention(&self.project, policy).await?;
        Ok(vec![Change::Policy(policy.clone())])
    }

    async fn resources(&self) -> Result<Resources> {
        self.host.resources(&self.project).await
    }

    async fn secrets(&self, request: Secrets) -> Result<Option<Vec<String>>> {
        let asked = matches!(request, Secrets::List);
        let names = self.host.secrets(&self.project, request).await?;
        Ok(asked.then_some(names))
    }

    async fn sealed(&self) -> Result<Option<(usize, usize)>> {
        Self::sealed(self).await.map(Some)
    }

    async fn tokens(&self, request: Tokens) -> Result<Reply> {
        self.host.tokens(&self.project, request).await
    }
}

#[test]
fn a_run_with_a_result_can_be_tagged() {
    let details =
        tl_engine::RunDetails::new("r".into(), "main", tl_types::RunStatus::Failed, Some("c".into()));
    let mut info = details.info;
    assert!(result(&info).is_err());
    for state in [RunState::Succeeded("c".into()), RunState::Partial("c".into())] {
        info.progress.state = state;
        assert_eq!(result(&info).unwrap(), "c");
    }
}
