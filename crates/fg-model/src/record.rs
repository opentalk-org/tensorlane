//! Catalog rows, read with `sqlx` (`FromRow`). The schema is two plain SQL files, `sql/sqlite.sql`
//! and `sql/postgres.sql`, with the same tables and columns. Ids, keys and states are stored in
//! their text forms (`TableId` as an integer) and times as microseconds since the epoch, so a
//! generic provider can serve them as SQL. Unsigned columns are `BIGINT` read through `i64`.

use crate::ids::{FileId, JobId, Key, TableId};
use serde::{Deserialize, Serialize};
use sqlx::{Database, Decode, Encode, Type, encode::IsNull, error::BoxDynError};

pub const SQLITE_SCHEMA: &str = include_str!("sql/sqlite.sql");
pub const POSTGRES_SCHEMA: &str = include_str!("sql/postgres.sql");

/// Microseconds since the epoch, UTC.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Default, Type, Serialize, Deserialize)]
#[sqlx(transparent)]
pub struct Time(pub i64);

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum JobState {
    #[default]
    Queued,
    Running,
    Succeeded,
    /// Some rows failed (`fg.errors`).
    Partial,
    Failed,
    Cancelled,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum TableKind {
    #[default]
    Editable,
    Op,
    View,
    /// A Lance system dataset written through publish (`fg.errors`, `fg.calls`, `fg.logs`).
    System,
}

/// What made a table version (catalog `versions.kind`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum VersionKind {
    #[default]
    Job,
    Edit,
    Restore,
    System,
}

/// A catalog column type stored as `$repr`, converted with `$to` and `$from`.
macro_rules! stored_as {
    ($($t:ty: $repr:ty, $to:expr, $from:expr;)+) => {$(
        impl<DB: Database> Type<DB> for $t
        where
            $repr: Type<DB>,
        {
            fn type_info() -> DB::TypeInfo {
                <$repr as Type<DB>>::type_info()
            }
            fn compatible(ty: &DB::TypeInfo) -> bool {
                <$repr as Type<DB>>::compatible(ty)
            }
        }
        impl<'q, DB: Database> Encode<'q, DB> for $t
        where
            $repr: Encode<'q, DB>,
        {
            fn encode_by_ref(&self, buf: &mut DB::ArgumentBuffer) -> Result<IsNull, BoxDynError> {
                let to: fn(&$t) -> Result<$repr, BoxDynError> = $to;
                to(self)?.encode(buf)
            }
        }
        impl<'r, DB: Database> Decode<'r, DB> for $t
        where
            $repr: Decode<'r, DB>,
        {
            fn decode(v: DB::ValueRef<'r>) -> Result<$t, BoxDynError> {
                let from: fn($repr) -> Result<$t, BoxDynError> = $from;
                from(<$repr>::decode(v)?)
            }
        }
    )+};
}

stored_as! {
    TableId: i64, |t| Ok(i64::try_from(t.0)?), |i| Ok(TableId(u64::try_from(i)?));
    FileId: i64, |f| Ok(i64::try_from(f.0)?), |i| Ok(FileId(u64::try_from(i)?));
    JobId: String, |j| Ok(j.to_string()), |s| Ok(s.parse()?);
    Key: String, |k| Ok(k.to_string()), |s| Ok(s.parse()?);
    Args: String, |a| Ok(serde_json::to_string(&a.0)?), |s| Ok(Args(serde_json::from_str(&s)?));
}

/// The argument columns a recipe reads, stored as a JSON list.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct Args(pub Vec<String>);

/// A table, view or system dataset; `definition`: view SQL or actor op JSON; `literal`: digest (O-D9).
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct Table {
    pub id: TableId,
    pub name: String,
    pub kind: TableKind,
    pub defined: Time,
    pub project_id: i64,
    pub store: Option<String>,
    pub doc: Option<String>,
    pub index_cols: String,
    pub disk_cache: bool,
    pub owner: Option<String>,
    pub definition: Option<String>,
    pub dropped: Option<Time>,
    pub literal: Option<Key>,
}

/// The visibility point: each table's committed version and the Lance version under it (O-D1).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, sqlx::FromRow)]
pub struct Head {
    pub table_id: TableId,
    #[sqlx(try_from = "i64")]
    pub version: u64,
    #[sqlx(try_from = "i64")]
    pub lance: u64,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, sqlx::FromRow)]
pub struct Version {
    pub table_id: TableId,
    #[sqlx(try_from = "i64")]
    pub version: u64,
    pub job: Option<JobId>,
    pub committed: Time,
    #[sqlx(try_from = "i64")]
    pub rows: u64,
    #[sqlx(try_from = "i64")]
    pub lance: u64,
    pub kind: VersionKind,
    pub round: Option<i64>,
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Recipe {
    pub table_id: TableId,
    pub column_name: String,
    pub op_key: Key,
    pub job: Option<JobId>,
    pub defined: Time,
    pub args: Args,
    /// The recipe key (op key and constants).
    pub recipe: Key,
    pub removed: Option<Time>,
}

/// A job; `ir` is the blob hash of its `Submit`, `targets`, `inputs`, `options` and `workers` JSON.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize, sqlx::FromRow)]
pub struct Job {
    pub id: JobId,
    pub name: Option<String>,
    pub status: JobState,
    pub submitted: Time,
    pub started: Option<Time>,
    pub finished: Option<Time>,
    pub git_commit: Option<String>,
    pub git_dirty_hash: Option<String>,
    /// The bundle's blob hash (64 hex), as `JobMeta.bundle` and `Env.bundle`.
    pub bundle: Option<String>,
    pub client_host: Option<String>,
    pub pinned: bool,
    pub project_id: i64,
    pub ir: Option<String>,
    pub targets: String,
    pub inputs: String,
    pub options: String,
    pub workers: String,
    pub error: Option<String>,
    /// `Job.progress` once the job ended: its final counts per op (JSON).
    #[serde(default)]
    pub progress: Option<String>,
    /// Pruned `.tlane` topology snapshot of what actually executed in this job.
    #[serde(default)]
    pub tlane: Option<String>,
    /// Pruned `.trun` execution/deploy snapshot of what actually executed in this job.
    #[serde(default)]
    pub trun: Option<String>,
    /// Pruned `.tvar` seed/variable bindings used by this job (if any).
    #[serde(default)]
    pub tvar: Option<String>,
    /// Context-free human description of what this run does.
    #[serde(default)]
    pub description: Option<String>,
}

/// A committed fragment (`fragment == id`) or cell run of `column_name` under `op_key` on `fragment`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct File {
    pub table_id: TableId,
    pub id: FileId,
    pub fragment: FileId,
    pub column_name: Option<String>,
    pub op_key: Option<Key>,
    pub value_type: Option<String>, // as `CellFile.value_type`
    #[sqlx(try_from = "i64")]
    pub version: u64,
    #[sqlx(try_from = "i64")]
    pub rows: u64,
    #[sqlx(try_from = "i64")]
    pub tail_start: u64,
    #[sqlx(try_from = "i64")]
    pub tail_end: u64,
    #[sqlx(try_from = "i64")]
    pub size: u64,
    /// The first version without this file.
    pub retired: Option<i64>,
    /// JSON list of the file's other tail runs (`TailRun`).
    pub extra: String,
    /// `DataFile.span` as JSON; empty for a cell file or one reconciled from Lance.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub span: String,
}

impl File {
    /// Returns the content-addressed `groups/<hash>.lance` key recorded in `extra`, if present.
    pub fn group_hash(&self) -> Option<Key> {
        if let Ok(runs) = serde_json::from_str::<Vec<crate::part::TailRun>>(&self.extra) {
            return runs.into_iter().find_map(|r| match r.map {
                crate::part::MapKind::Group(k) => Some(k),
                _ => None,
            });
        }
        if self.extra.contains("ext_parquet") {
            let v: serde_json::Value = serde_json::from_str(&self.extra).ok()?;
            return v.get("ext_parquet")?.get("group_hash")?.as_str()?.parse().ok();
        }
        None
    }

    /// Returns the content-addressed `edges/<edge>/<group>.lance` keys recorded in `extra`, if present.
    pub fn edge_keys(&self) -> Option<(Key, Key)> {
        let runs: Vec<crate::part::TailRun> = serde_json::from_str(&self.extra).ok()?;
        runs.into_iter().find_map(|r| match r.map {
            crate::part::MapKind::Edge { edge, group } => Some((edge, group)),
            _ => None,
        })
    }

    /// Returns the `Writer` source provenance / virtual-forwarding descriptor in `extra`, if present.
    pub fn source_ref(&self) -> Option<crate::part::SourceRef> {
        let runs: Vec<crate::part::TailRun> = serde_json::from_str(&self.extra).ok()?;
        runs.into_iter().find_map(|r| match r.map {
            crate::part::MapKind::SourceRef(s) => Some(s),
            _ => None,
        })
    }
}

/// Every row of `fragment` has a cell of `column_name` under `op_key`, from `files_read` (comma list).
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, sqlx::FromRow)]
pub struct Coverage {
    pub table_id: TableId,
    pub fragment: FileId,
    pub column_name: String,
    pub op_key: Key,
    pub files_read: String,
    pub sample: Option<String>,
    pub recipe: Key,
}

/// What a stateful call is (catalog `chains.kind`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum ChainKind {
    Source,
    Stream,
    Bucket,
    Group,
    Loop,
    Actor,
    View,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub enum ChainStatus {
    Open,
    Returned,
    Failed,
}

/// A catalog row type that `Catalog::rows` and `Catalog::put` read and upsert generically.
pub trait Record: Send + Unpin + 'static {
    const TABLE: &'static str;
    /// The primary key columns.
    const KEY: &'static [&'static str];
}

/// `SELECT * FROM <table> WHERE <filter> ORDER BY <order> LIMIT <limit>`, `?` bound to `binds`.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct Query {
    pub filter: Option<String>,
    pub binds: Vec<serde_json::Value>,
    pub order: Option<String>,
    pub limit: Option<u64>,
}

macro_rules! records {
    ($($t:ty: $table:literal [$($k:literal),+];)+) => {$(
        impl Record for $t {
            const TABLE: &'static str = $table;
            const KEY: &'static [&'static str] = &[$($k),+];
        }
    )+};
}
pub(crate) use records;

records! {
    Job: "jobs" ["id"];
}

#[cfg(test)]
#[path = "tests/record.rs"]
mod tests;
