//! What runs left behind: `jobs`, `calls`, `errors` and `logs`, and the versions of a branch. A branch can have any
//! number of commits, so they are read one after another, and only as far as the query goes.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Map, Result, Set, runtime};
use tl_refs::{RefKeys, RefListEntry};
use tl_run::CommitId;
use tl_tables::{BatchStream, PinRef, TableStore};
use tl_types::{Commit, FailedRunRecord, RunRecord, RunStatus, TableRoot};

use super::schema::{CallRow, ErrorRow, JobRow, LogRow, SystemRow, Time, VersionRow, schema};
use super::system::{decode, json, known};
use super::{Relation, Snapshot};
use crate::engine::LocalEngine;
use crate::rows::scan;

/// Refs that are listed together, and rows of one page.
pub(super) const PAGE: usize = 1000;

/// Kept with each run. The other tables are computed when somebody asks.
const PERSISTED: [&str; 4] = [JobRow::TABLE, CallRow::TABLE, ErrorRow::TABLE, LogRow::TABLE];

pub(super) fn persisted(table: &str) -> bool {
    PERSISTED.contains(&table)
}

/// What one run has for a table.
enum Part {
    Stored(Box<(TableStore, TableRoot)>),
    Page(RecordBatch),
}

/// The status with a name, or `None` for an unknown one.
pub(crate) fn status_of(name: &str) -> Option<RunStatus> {
    use RunStatus::{Active, Cancelled, Cancelling, Failed, Partial, Succeeded};
    let all = [Active, Cancelling, Succeeded, Partial, Failed, Cancelled];
    all.into_iter().find(|status| status_name(*status) == name)
}

pub(crate) fn status_name(status: RunStatus) -> &'static str {
    match status {
        RunStatus::Active => "active",
        RunStatus::Cancelling => "cancelling",
        RunStatus::Succeeded => "succeeded",
        RunStatus::Partial => "partial",
        RunStatus::Failed => "failed",
        RunStatus::Cancelled => "cancelled",
    }
}

/// `columns` of pages that have all.
pub(super) fn projected(pages: BatchStream, columns: Vec<usize>) -> BatchStream {
    Box::pin(pages.map(move |page| super::relation::project(&page?, &columns)))
}

impl LocalEngine {
    /// Live refs below a prefix, page by page.
    pub(crate) fn listed(&self, prefix: impl Into<String>) -> BoxStream<'static, Result<RefListEntry>> {
        let (engine, prefix) = (self.clone(), prefix.into());
        let pages = stream::try_unfold(Some(None::<String>), move |after| {
            let (engine, prefix) = (engine.clone(), prefix.clone());
            async move {
                let Some(after) = after else { return Ok(None) };
                let page = engine.stores().refs().list(&prefix, after.as_deref(), PAGE).await?;
                let next = page.last().filter(|_| page.len() == PAGE).map(|entry| Some(entry.key.clone()));
                Ok::<_, tl_core::Error>(Some((stream::iter(page.into_iter().map(Ok)), next)))
            }
        });
        pages.try_flatten().boxed()
    }

    /// A version and all before it that the store still has, the newest first.
    pub(crate) fn history(
        &self,
        tip: Option<(CommitId, Commit)>,
    ) -> BoxStream<'static, Result<(CommitId, Commit)>> {
        enum Next {
            Known(Box<(CommitId, Commit)>),
            Parent(CommitId),
        }
        let engine = self.clone();
        let first = tip.map(|tip| Next::Known(Box::new(tip)));
        let history = stream::try_unfold(first, move |next| {
            let engine = engine.clone();
            async move {
                let (id, commit) = match next {
                    None => return Ok(None),
                    Some(Next::Known(found)) => *found,
                    Some(Next::Parent(id)) => match engine.find_commit(&id).await? {
                        Some(commit) => (id, commit),
                        None => return Ok(None),
                    },
                };
                let parent = commit.parent.clone().map(Next::Parent);
                Ok(Some(((id, commit), parent)))
            }
        });
        history.boxed()
    }

    /// One table of all runs behind a version. At the tip of a branch also of its failed and active runs, which
    /// have no version.
    pub(super) fn left_by_runs(&self, table: &str, at: &Snapshot) -> Relation {
        let (engine, at) = (self.clone(), at.clone());
        let table = PERSISTED.into_iter().find(|name| *name == table).unwrap_or(JobRow::TABLE);
        Relation::Live(Arc::new(move |columns| engine.read_runs(table, &at, columns)))
    }

    fn read_runs(&self, table: &'static str, at: &Snapshot, columns: Vec<usize>) -> BatchStream {
        let engine = self.clone();
        let stored = move |commit: &Commit| {
            Some(Part::Stored(Box::new((engine.tables_of(commit), commit.sys_tables.get(table)?.clone()))))
        };
        let (own, mut repeated) = (stored.clone(), None);
        let finished = self.history(at.tip()).try_filter_map(move |(id, commit)| {
            // A compacted commit repeats the one that it replaced, whose own data may be gone.
            let part = if repeated.as_ref() == Some(&id) { None } else { own(&commit) };
            repeated.clone_from(&commit.compacted_from);
            std::future::ready(Ok(part))
        });
        let mut parts = finished.boxed();
        if let Some(branch) = at.branch.clone() {
            let (engine, own) = (self.clone(), branch.clone());
            let failed = self.listed(RefKeys::failures()).try_filter_map(move |entry| {
                let (engine, own, stored) = (engine.clone(), own.clone(), stored.clone());
                async move {
                    let failed: FailedRunRecord = decode(&entry)?;
                    if failed.branch != own {
                        return Ok(None);
                    }
                    let commit = engine.find_commit(&failed.partial_commit).await?;
                    match commit.as_ref().and_then(stored) {
                        // The run left nothing, or that is gone, but not that it failed.
                        None if table == JobRow::TABLE => lost_job(failed).map(Some),
                        part => Ok(part),
                    }
                }
            });
            parts = parts.chain(failed).boxed();
            if table == JobRow::TABLE {
                let active = self.listed(RefKeys::runs()).try_filter_map(move |entry| {
                    let row = decode(&entry).and_then(|record| active_job(record, &branch));
                    std::future::ready(row)
                });
                parts = parts.chain(active).boxed();
            }
        }
        if table == JobRow::TABLE {
            return self.with_pins(parts, columns);
        }
        let fields = schema(table).unwrap_or_default();
        let read = move |part| read_part(part, fields.clone(), columns.clone());
        Box::pin(parts.and_then(read).try_flatten())
    }

    /// Rows of `jobs`. A pin can come long after the run that it protects, so no run knows about its own.
    fn with_pins(&self, parts: BoxStream<'static, Result<Part>>, columns: Vec<usize>) -> BatchStream {
        let fields = JobRow::schema();
        let place = fields.iter().position(|field| field.name == "pinned");
        let pins = self.listed(RefKeys::pins());
        let all: Vec<_> = (0..fields.len()).collect();
        let pages = async move {
            let pinned: Set<String> = pins
                .map(|pin| Ok::<_, tl_core::Error>(decode::<PinRef>(&pin?)?.run_id))
                .try_collect()
                .await?;
            let read = move |part| read_part(part, fields.clone(), all.clone());
            let pages = parts.and_then(read).try_flatten().map(move |page: Result<RecordBatch>| {
                let page = page?;
                let mut columns = page.columns().to_vec();
                let ids = page.column(0).as_string::<i32>();
                let flags = ids.iter().map(|id| Some(id.is_some_and(|id| pinned.contains(id))));
                if let Some(place) = place {
                    columns[place] = Arc::new(flags.collect::<BooleanArray>()) as ArrayRef;
                }
                RecordBatch::try_new(page.schema(), columns).map_err(runtime)
            });
            Ok::<_, tl_core::Error>(pages)
        };
        projected(Box::pin(stream::once(pages).try_flatten()), columns)
    }

    pub(super) fn history_of(&self, at: &Snapshot) -> Relation {
        let (engine, at) = (self.clone(), at.clone());
        Relation::Live(Arc::new(move |columns| {
            let pages = engine.history(at.tip()).map_ok(version_row).try_chunks(PAGE);
            let pages = pages.map(|rows| VersionRow::batch(&rows.map_err(|failed| failed.1)?));
            projected(Box::pin(pages), columns)
        }))
    }
}

async fn read_part(part: Part, fields: tl_graph::Schema, columns: Vec<usize>) -> Result<BatchStream> {
    match part {
        Part::Stored(stored) => scan(&stored.0, &stored.1, &fields, Some(columns)).await,
        Part::Page(page) => Ok(projected(Box::pin(stream::iter([Ok(page)])), columns)),
    }
}

fn version_row((id, commit): (CommitId, Commit)) -> VersionRow {
    VersionRow {
        commit_id: id,
        parent: commit.parent,
        job: known(&commit.git.run_id),
        git_sha: known(&commit.git.git_sha),
        message: known(&commit.git.run_message),
        tables: commit.tables.len() as u64,
        created_at: Time(commit.created_ms),
    }
}

/// IDs of runs start with the time at which they were made.
pub(crate) fn made(run_id: &str) -> Option<Time> {
    let (seconds, nanos) = uuid::Uuid::try_parse(run_id).ok()?.get_timestamp()?.to_unix();
    Some(Time(seconds * 1000 + u64::from(nanos) / 1_000_000))
}

fn lost_job(failed: FailedRunRecord) -> Result<Part> {
    let row = JobRow {
        status: status_name(RunStatus::Failed).into(),
        submitted: made(&failed.run_id).unwrap_or(Time(failed.failed_ms)),
        finished: Some(Time(failed.failed_ms)),
        targets: "[]".into(),
        options: json(&Map::from([("branch", &failed.branch)]))?,
        id: failed.run_id,
        ..JobRow::default()
    };
    JobRow::batch(&[row]).map(Part::Page)
}

/// The row of a run in progress. All others are in a commit.
fn active_job(record: RunRecord, branch: &str) -> Result<Option<Part>> {
    let status = match record.status {
        RunStatus::Active if record.cancel_requested => RunStatus::Cancelling,
        status => status,
    };
    if record.branch != branch || !matches!(status, RunStatus::Active | RunStatus::Cancelling) {
        return Ok(None);
    }
    let options = Map::from([("branch", &record.branch), ("owner", &record.owner_peer_id)]);
    let submitted = made(&record.run_id).unwrap_or(Time(record.heartbeat_ms));
    let row = JobRow {
        name: record.name,
        status: status_name(status).into(),
        submitted,
        started: Some(submitted),
        git_sha: known(&record.git.git_sha),
        base_git_sha: record.git.base_git_sha,
        dirty_worktree: record.git.dirty_worktree,
        run_message: known(&record.git.run_message),
        targets: json(&record.targets)?,
        options: json(&options)?,
        id: record.run_id,
        ..JobRow::default()
    };
    JobRow::batch(&[row]).map(|page| Some(Part::Page(page)))
}
