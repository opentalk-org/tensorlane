use super::{CommitId, Deserialize, Map, RunId, Serialize};

/// Names bound by the archived program and available at one immutable commit.
#[derive(Debug, Serialize, Deserialize)]
pub struct SnapshotTables {
    pub run_id: RunId,
    pub names: Vec<String>,
    pub next: Option<String>,
}

/// A read-only workbench query. A live read must still match the requested
/// head. A page limits the input to a contiguous range in one row domain.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub commit: CommitId,
    pub live: bool,
    pub block: Option<u64>,
    pub position: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub trace: bool,
    /// Select a public field's producer rather than the table's row producer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_column: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Snapshot {
    pub commit: CommitId,
    pub git_sha: String,
    pub run_id: RunId,
    pub tables: Map<String, TableInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<Vec<TraceRow>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traced: Option<TracedColumn>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TracedColumn {
    pub name: String,
    pub operation: String,
    pub port: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableInfo {
    pub rows: u64,
    pub blocks: u64,
    pub block: u64,
    pub next: u64,
    pub producer: String,
    pub port: String,
    pub domain: String,
    pub columns: Map<String, ColumnInfo>,
    pub operation: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub producer: String,
    pub version: Option<String>,
    pub key: bool,
    #[serde(default)]
    pub display_type: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceRow {
    pub table: String,
    pub producer: String,
    pub port: String,
    pub position: u64,
    pub id: String,
    pub relation: String,
    pub emission: Option<u64>,
    pub python: Option<PythonInputs>,
}

/// Only unambiguous row projections. Never transport literal or secret arguments.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PythonInputs {
    pub file: String,
    pub symbol: String,
    pub positional: Vec<String>,
    pub named: Map<String, String>,
}
