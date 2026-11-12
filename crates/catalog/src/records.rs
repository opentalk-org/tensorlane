use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableRow {
    pub name: String,
    pub kind: String,
    pub next_pos: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecipeRow {
    pub table_name: String,
    pub column: String,
    pub op_key: String,
    pub version: String,
    pub job: Option<String>,
    pub defined: i64,
}

/// Recipe version of a column whose recipe was removed (`del t["c"]`).
pub const DELETED: &str = "deleted-";

impl RecipeRow {
    /// Whether this recipe removes the column (`del t["c"]`).
    pub fn removed(&self) -> bool {
        self.version.starts_with(DELETED)
    }
}

/// A current source of a table (`t.sources[name] = input`), recorded by the job that
/// defined it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRow {
    pub name: String,
    pub rank: i64,
    pub input: String,
    pub job: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OpRow {
    pub name: String,
    pub op_key: String,
    pub code_hash: String,
    pub packages: String,
    pub reaches: String,
    pub init: String,
    pub args: String,
    pub defined_in_job: Option<String>,
    pub doc: Option<String>,
    /// The op key whose cells this code uses (`p.run(keep=[op])`); read only.
    pub keeps: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct JobRow {
    pub id: String,
    pub name: Option<String>,
    pub status: String,
    pub submitted: i64,
    pub started: Option<i64>,
    pub finished: Option<i64>,
    pub git_commit: Option<String>,
    pub git_dirty_hash: Option<String>,
    /// The hash of the job's code bundle; `None` for jobs rebuilt from commit logs.
    pub bundle: Option<String>,
    pub client_host: Option<String>,
    /// JSON list of target descriptions.
    pub targets: String,
    pub pinned: bool,
    /// JSON list of `{node, table, version}`.
    pub inputs: String,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CallRow {
    pub id: String,
    pub job: String,
    pub op: String,
    pub call_key: String,
    pub table: Option<String>,
    pub status: String,
    pub rows_out: i64,
    pub result_blob: Option<String>,
    pub cursor: Option<String>,
    pub started: i64,
    pub finished: Option<i64>,
    pub base: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkerRow {
    pub name: String,
    pub process: String,
    pub host: String,
    pub env: Option<String>,
    pub cpu: f64,
    pub gpu: f64,
    pub memory: String,
    pub ops: String,
    pub transport: String,
    pub started: i64,
    pub alive: bool,
    pub status: WorkerStatus,
    /// Why it waits or exited (`None` while starting or running).
    pub reason: Option<String>,
}

/// Where a worker process is in its life (`fg.workers.status`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkerStatus {
    Starting,
    Running,
    /// Not started yet: the node lacks what it needs (`reason`).
    Waiting,
    Exited,
}

impl WorkerStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            WorkerStatus::Starting => "starting",
            WorkerStatus::Running => "running",
            WorkerStatus::Waiting => "waiting",
            WorkerStatus::Exited => "exited",
        }
    }

    pub fn parse(s: &str) -> Option<WorkerStatus> {
        Some(match s {
            "starting" => WorkerStatus::Starting,
            "running" => WorkerStatus::Running,
            "waiting" => WorkerStatus::Waiting,
            "exited" => WorkerStatus::Exited,
            _ => return None,
        })
    }
}

/// A view's definition, so `p.sql` can read views that store no rows (`store=False`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewRow {
    pub name: String,
    pub sql: String,
    /// JSON object of bound parameters.
    pub params: String,
    pub stored: bool,
}

/// What a job's plan records for one part of a table its listed nodes write.
#[derive(Clone, Debug)]
pub struct Identity {
    pub table: String,
    /// "" for the table's rows, else a computed column.
    pub part: String,
    /// The node's identity (its definition and what it reads), hex.
    pub key: String,
    /// The node's own definition (`code_key`), hex.
    pub code: String,
}

/// A job that committed a part of a table (`Catalog::writers`).
#[derive(Clone, Debug)]
pub struct Writer {
    pub job: String,
    /// "succeeded" or "partial": every row it read got the part's cells from its code.
    pub complete: bool,
    /// What the job recorded of its code for the part.
    pub code: WriterCode,
    /// The job ran with `limit=`: the part holds a sample.
    pub limited: bool,
}

/// The code a job recorded for a part it committed.
#[derive(Clone, Debug, PartialEq)]
pub enum WriterCode {
    /// Its listed node's code key, hex.
    Recorded(String),
    /// The job recorded code keys, none for this part: it committed rows whose cells of the
    /// part it did not compute.
    NotComputed,
    /// The job recorded no code keys at all (a store from before 0.4.0, or a catalog rebuilt
    /// without them).
    Unrecorded,
}
