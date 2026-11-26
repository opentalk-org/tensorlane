//! Catalog rows (spec 5.51).

use serde::{Deserialize, Serialize};

use crate::tables::TableKind;

/// changed: `next_pos` goes (spec 5.51); `kind` is the typed `TableKind`, stored and
/// serialized as its `as_str` text (dedup D23), so no caller compares strings.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableRow {
    pub name: String,
    #[serde(with = "kind_text")]
    pub kind: TableKind,
    pub created: i64,
}

/// `TableKind` as its catalog text ("op_output", ...), not the variant name.
mod kind_text {
    use serde::{Deserialize, Deserializer, Serializer};

    use crate::tables::TableKind;

    pub fn serialize<S: Serializer>(k: &TableKind, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(k.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<TableKind, D::Error> {
        let s = String::deserialize(d)?;
        TableKind::parse(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown table kind {s:?}")))
    }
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

/// `keeps`: the op key whose cells this code uses (`p.run(keep=[op])`); read only.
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
    pub keeps: Option<String>,
}

/// `bundle`: the hash of the job's code bundle; `targets`: JSON list of target descriptions;
/// `inputs`: JSON table → version, or `{"value": <call>, "blob": <hash>}` (spec 5.51, 6.43);
/// `outputs`: JSON table → the job's last version there (spec 5.51).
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
    pub bundle: Option<String>,
    pub client_host: Option<String>,
    pub targets: String,
    pub pinned: bool,
    pub inputs: String,
    pub outputs: String,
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

/// `reason`: why it waits or exited (`None` while starting or running).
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

const WORKER_STATUS: [(WorkerStatus, &str); 4] = [
    (WorkerStatus::Starting, "starting"),
    (WorkerStatus::Running, "running"),
    (WorkerStatus::Waiting, "waiting"),
    (WorkerStatus::Exited, "exited"),
];

impl WorkerStatus {
    pub fn as_str(self) -> &'static str {
        WORKER_STATUS
            .iter()
            .find(|(w, _)| *w == self)
            .map_or("", |(_, s)| *s)
    }

    pub fn parse(s: &str) -> Option<WorkerStatus> {
        WORKER_STATUS.iter().find(|(_, t)| *t == s).map(|(w, _)| *w)
    }
}

/// A view's definition, so `p.sql` can read views that store no rows (`store=False`);
/// `params`: JSON object of bound parameters.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewRow {
    pub name: String,
    pub sql: String,
    pub params: String,
    pub stored: bool,
}

/// What a job's plan records for one part of a table its listed nodes write: `part` "" for
/// the table's rows, else a computed column; `key` the node's identity (its definition and
/// what it reads), hex; `code` the node's own definition (`code_key`), hex.
#[derive(Clone, Debug)]
pub struct Identity {
    pub table: String,
    pub part: String,
    pub key: String,
    pub code: String,
}

/// A job that committed a part of a table (`Catalog::writers`). `complete`: "succeeded" or
/// "partial", every row it read got the part's cells from its code; `code`: what the job
/// recorded of its code for the part; `limited`: it ran with `limit=`, the part holds a sample.
#[derive(Clone, Debug)]
pub struct Writer {
    pub job: String,
    pub complete: bool,
    pub code: WriterCode,
    pub limited: bool,
}

/// The code a job recorded for a part it committed.
#[derive(Clone, Debug, PartialEq)]
pub enum WriterCode {
    /// Its listed node's code key, hex.
    Recorded(String),
    /// The job recorded code keys, none for this part.
    NotComputed,
    /// The job recorded no code keys at all.
    Unrecorded,
}

/// A `kept` row (`keep=`, memory note `keep-approved`).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct KeptRow {
    pub name: String,
    pub op_key: String,
    pub keeps: String,
}

/// A `leases` row (spec 5.51), one per lease. `sets`: the JSON of its
/// `fg_protocol::SetRange`s (`fg.nodes.leases`). `status`: `running` at lease, `done` at its
/// `lease_done`, `moved` when fenced by a re-lease or hand-off, `cancelled` when fenced in a
/// cancel.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LeaseRow {
    pub job: String,
    pub generation: u64,
    pub node: String,
    pub sets: String,
    pub status: String,
    pub started: i64,
    pub finished: Option<i64>,
}
