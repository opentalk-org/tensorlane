use fg_core::{Key, Result};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};

/// A durable commit reported by a node runtime (`Commit` / `Ack`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitRecord {
    pub job_id: String,
    pub table: String,
    pub lance_version: u64,
    pub rows: u64,
    /// `Some`: the commit wrote only these computed columns' cells; `None`: it wrote rows.
    #[serde(default)]
    pub columns: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CallStatus {
    Running,
    Succeeded,
    Failed,
    /// Stopped early by `limit=`: not a cache hit for a full run.
    Partial,
    Cancelled,
}

impl CallStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            CallStatus::Running => "running",
            CallStatus::Succeeded => "succeeded",
            CallStatus::Failed => "failed",
            CallStatus::Partial => "partial",
            CallStatus::Cancelled => "cancelled",
        }
    }
    pub fn parse(s: &str) -> CallStatus {
        match s {
            "succeeded" => CallStatus::Succeeded,
            "failed" => CallStatus::Failed,
            "partial" => CallStatus::Partial,
            "cancelled" => CallStatus::Cancelled,
            _ => CallStatus::Running,
        }
    }
}

/// One streaming, source or set-based call: the coordinator keeps one record per call (never
/// per row) so the next run can find it by call key.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallRecord {
    pub id: String,
    pub job_id: String,
    pub op: String,
    pub call_key: Key,
    pub table: Option<String>,
    pub status: CallStatus,
    pub rows_out: u64,
    /// Blob hash of the Arrow IPC encoding of the return value (`.result`).
    pub result_blob: Option<String>,
    /// JSON of the final read positions.
    pub cursor: Option<String>,
    /// The call site (`CallPlan::base`).
    #[serde(default)]
    pub base: Option<Key>,
}

/// Per-op counters reported while a job runs (`job.progress()`), and the microseconds the
/// stage computing the op waited (`fg.edges`): for input, for its own capacity (every
/// lane busy), and for room downstream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Progress {
    pub rows_in: u64,
    pub done: u64,
    pub cached: u64,
    pub failed: u64,
    #[serde(default)]
    pub starved_us: u64,
    #[serde(default)]
    pub saturated_us: u64,
    #[serde(default)]
    pub blocked_us: u64,
    /// Rows its stage read from storage (`fg.edges.read`).
    #[serde(default)]
    pub read: u64,
}

/// A fragment of a table whose consumer's cells are current under `base` while its data
/// files hash to `digest` (redesign rule 9, `fg_store::coverage`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Covered {
    pub consumer: String,
    pub fragment: u64,
    pub base: String,
    pub digest: String,
    /// The table version the digest was taken at: a row replaces only an older one.
    pub version: u64,
    /// The consumer's reads as field ids (JSON `fg_store::coverage::Spec`): compaction
    /// recomputes digests of the fragments it writes from it.
    #[serde(default)]
    pub spec: String,
}

impl std::ops::AddAssign for Progress {
    fn add_assign(&mut self, d: Progress) {
        self.rows_in += d.rows_in;
        self.done += d.done;
        self.cached += d.cached;
        self.failed += d.failed;
        self.starved_us += d.starved_us;
        self.saturated_us += d.saturated_us;
        self.blocked_us += d.blocked_us;
        self.read += d.read;
    }
}

/// The node runtime's view of the coordinator. In test mode it is a direct call; on a
/// cluster the same calls travel as FGP messages.
pub trait ControlPlane: Send + Sync {
    fn committed(&self, record: CommitRecord) -> BoxFuture<'_, Result<u64>>;
    fn find_call(&self, call_key: Key) -> BoxFuture<'_, Result<Option<CallRecord>>>;
    fn record_call(&self, record: CallRecord) -> BoxFuture<'_, Result<()>>;
    /// The newest succeeded call of a call site.
    fn latest_call(&self, base: Key) -> BoxFuture<'_, Result<Option<CallRecord>>>;
    fn progress(&self, job_id: &str, op: &str, delta: Progress);
    fn is_cancelled(&self, job_id: &str) -> bool;
    /// Bring the key index of `cache:<op>` up to date (`fg_store::cache::index_cache`): before a job
    /// probes it and after it wrote entries. The coordinator does it, as it commits every
    /// other write of the cache.
    fn index_cache(&self, op: &str) -> BoxFuture<'_, Result<()>>;
    /// The home node of a split job reports the version of `table` holding every row its
    /// source wrote (`SplitPlan::tailed`).
    fn report_produced(&self, table: &str, version: u64) -> BoxFuture<'_, Result<()>>;
    /// The version `report_produced` reported for `table`, asked by a partition lease;
    /// `None` until the home node reported it.
    fn produced(&self, table: &str) -> BoxFuture<'_, Result<Option<u64>>>;
    /// After the stage's cells committed: record the coverage of the `fragments` of `table`
    /// job `job` read at version `read`, for `consumers` (`{"consumers": [Consumer..],
    /// "hits": [..]}`, the stage's `fg.calls` hit templates); a stale lease's are refused.
    fn cover(
        &self,
        job: &str,
        table: &str,
        read: u64,
        fragments: Vec<u64>,
        consumers: serde_json::Value,
    ) -> BoxFuture<'_, Result<()>>;
}

/// Where the processes of one worker definition run in a job: `count` processes on node
/// `node`, reachable by peers at `addr`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Placement {
    pub worker: String,
    pub node: String,
    pub host: String,
    pub addr: Option<String>,
    pub count: u32,
    /// Why no node can hold the worker (then `count` is 0 and `node` empty): the job fails
    /// with it only once one of its ops has rows to compute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unplaced: Option<String>,
}
