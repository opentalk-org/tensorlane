//! Where a project is, and everything that commands ask of one. A local project is an engine in this process,
//! and a remote one is `tl-server` over HTTP. Commands do not know which they talk to.
use std::{num::NonZeroU32, num::NonZeroU64, sync::Arc, time::Duration};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use serde_json::Value;
use tl_api::{
    BranchChange, BranchHead, Change, CommitDelta, EditAction, FailurePage, Gc, HistoryEntry, Inspection,
    PlanSummary, ProjectSchema, Query, Reply, Resources, RunInfo, Secrets, Snapshot, SnapshotTables,
    TagChange, TagPage, Target, Tokens,
};
use tl_client::{Migrated, Shared, Transfer, Transferred};
use tl_core::{Error, Result, invalid};
use tl_run::{CommitId, GcPolicy};

use crate::{
    LocalHost,
    settings::{Location, Selected},
};

mod code;
mod local;
mod remote;
mod sources;

pub(crate) use code::{Code, MAX_FILE, Revised, plain};
pub(crate) use local::Local;
pub(crate) use remote::fault;
pub(crate) use sources::{Wanted, shown, version};

/// What to plan or run.
#[derive(Clone)]
pub(crate) struct Order {
    pub target: Target,
    /// The source that a server gets and runs. Without it, it runs what it has.
    pub snapshot: Option<crate::hosted::Snapshot>,
    /// One ordered `--cache` program.
    pub cache: Option<String>,
    /// The version whose data it starts from.
    pub from: Option<String>,
    /// Only the first rows, into a branch of its own.
    pub try_rows: Option<NonZeroU64>,
    pub locked: bool,
    pub message: String,
    pub expected_plan_hash: Option<String>,
}

/// What to repeat of a failed run.
pub(crate) struct Again {
    /// The latest failed one without an ID.
    pub run: Option<String>,
    pub only_errors: bool,
    pub filter: Option<String>,
    pub workers: Option<NonZeroU32>,
}

/// One table to share.
pub(crate) struct Share {
    pub table: String,
    pub at: String,
    pub columns: Vec<String>,
    pub filter: Option<String>,
}

/// Another store, as this one calls and reaches it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    pub name: String,
    pub url: String,
}

impl Peer {
    /// Whether a `tl server` has it, which takes no objects and opens no other store.
    pub fn served(&self) -> bool {
        let scheme = self.url.split_once("://").map(|(scheme, _)| scheme.to_ascii_lowercase());
        matches!(scheme.as_deref(), Some("http" | "https"))
    }
}

/// An answer for the table views of an editor.
pub(crate) struct Inspected {
    pub snapshot: Snapshot,
    /// Names with their Arrow types, or `File` for what refers to a stored file.
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Value>,
}
/// What such a view may hold.
const INSPECTED_ROWS: usize = 501;
const INSPECTED_BYTES: usize = 8 << 20;

fn too_large() -> Error {
    invalid("the result is too large to inspect: use LIMIT 500 or fewer columns")
}

#[async_trait]
pub(crate) trait Place: Send + Sync {
    async fn plan(&self, order: Order) -> Result<PlanSummary>;
    /// Run to the end, or with `detach` return as soon as the run has started.
    async fn run(&self, order: Order, detach: bool) -> Result<RunInfo>;
    /// Run now and again as inputs change. Here this lasts until Ctrl-C, and a server goes on by itself.
    async fn follow(&self, order: Order, debounce: Duration) -> Result<RunInfo>;
    async fn retry(&self, again: Again) -> Result<RunInfo>;
    async fn cancel(&self, run: &str) -> Result<bool>;
    /// A run of the branch, or its latest one.
    async fn run_info(&self, run: Option<&str>) -> Result<RunInfo>;
    /// The same once it ends or `limit` is over, whatever became of it.
    async fn settled(&self, run: Option<&str>, limit: Duration) -> Result<RunInfo>;
    /// Source that a run used.
    async fn source(&self, run: &str, wanted: Wanted) -> Result<Value>;
    /// The version that a branch, tag or commit stands for.
    async fn version(&self, reference: &str) -> Result<Revised>;
    /// The archived files of a version, or `None` if nobody kept them. `name` is a branch or tag that has it.
    async fn code(&self, of: &Revised, name: &str, wanted: code::Wanted<'_>) -> Result<Option<Code>>;
    /// Failed operations of the branch whose names start with `prefix`.
    async fn failures(&self, prefix: &str, after: Option<(String, String)>) -> Result<FailurePage>;
    /// Every later state of a run up to its last one.
    fn states(&self, info: &RunInfo) -> BoxStream<'static, Result<RunInfo>>;

    /// `at` is a branch, tag or commit instead of the selected branch.
    async fn sql(&self, query: Query, at: Option<&str>) -> Result<BoxStream<'static, Result<RecordBatch>>>;
    /// Rows of one version with what is known of the tables that the query reads.
    async fn inspect(&self, statement: String, read: Inspection) -> Result<Inspected>;
    /// Names of the tables of a version, after one of them.
    async fn tables(&self, commit: &str, after: Option<String>) -> Result<SnapshotTables>;
    async fn edit(&self, table: &str, action: EditAction, rows: Vec<Value>) -> Result<CommitId>;
    async fn schema(&self, commit: Option<String>) -> Result<ProjectSchema>;
    async fn deltas(
        &self,
        table: &str,
        since: Option<String>,
    ) -> Result<BoxStream<'static, Result<CommitDelta>>>;

    /// From a branch, tag or commit instead of the selected branch.
    async fn log(&self, from: Option<&str>, limit: u32) -> Result<Vec<HistoryEntry>>;
    async fn diff(&self, before: &str, after: &str) -> Result<Vec<Change>>;
    async fn branches(&self) -> Result<Vec<BranchHead>>;
    async fn change_branch(&self, name: &str, change: BranchChange) -> Result<Option<CommitId>>;
    /// Tags after one called `after`. The last page is empty.
    async fn tags(&self, after: Option<(String, String)>) -> Result<TagPage>;
    /// Name the result of a run.
    async fn tag(&self, name: &str, run: Option<&str>) -> Result<()>;
    async fn untag(&self, name: &str) -> Result<()>;
    /// Create or remove exactly this tag.
    async fn change_tag(&self, name: &str, commit: &str, change: TagChange) -> Result<()>;
    async fn pins(&self) -> Result<Vec<Change>>;
    async fn pin(&self, target: &str, at: Option<&str>) -> Result<Vec<Change>>;
    async fn unpin(&self, id: &str) -> Result<()>;

    async fn share(&self, share: Share) -> Result<Shared>;
    async fn revoke_share(&self, id: &str) -> Result<bool>;
    async fn transfer(
        &self,
        transfer: Transfer,
        peer: &Peer,
        branch: &str,
        slice: Option<&str>,
        tables: &[String],
    ) -> Result<Transferred>;
    async fn migrate_refs(&self, to: &str) -> Result<Migrated>;

    async fn gc(&self, gc: Gc) -> Result<Vec<Change>>;
    async fn policy(&self) -> Result<Vec<Change>>;
    async fn set_policy(&self, policy: &GcPolicy) -> Result<Vec<Change>>;
    async fn resources(&self) -> Result<Resources>;
    /// Their names, where the request asks for them.
    async fn secrets(&self, request: Secrets) -> Result<Option<Vec<String>>>;
    /// How many secrets there are and how many of those do not open, or `None` where nobody can tell from here.
    async fn sealed(&self) -> Result<Option<(usize, usize)>>;
    async fn tokens(&self, request: Tokens) -> Result<Reply>;
}

/// Open the project that a command selected.
pub(crate) async fn open(selected: &Selected, host: &Arc<dyn LocalHost>) -> Result<Box<dyn Place>> {
    Ok(match &selected.location {
        Location::Local(_) | Location::Bucket(_) => {
            let project = selected.local("this command")?;
            Box::new(local::Local::open(host.clone(), project, selected.branch.clone()).await?)
        }
        Location::Remote { alias, project } => {
            let endpoint = crate::auth::remote(alias)?;
            let branch = selected.branch.clone();
            Box::new(remote::Remote::open(&endpoint, project, branch).await?)
        }
    })
}
