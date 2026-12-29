//! What a stage computes, over which rows, under which selection.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map};
use tl_graph::{ActorId, Field, NodeId, PortId, SlotKey};

use crate::proof::WorkIndex;

/// One logical stage. The run owner splits it into bounded `WorkUnit`s.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageWork {
    pub node_id: NodeId,
    pub canonical_op_hash: Hash,
    pub work: WorkKind,
    pub volume: WorkVolume,
    pub mask: MaskSpec,
    pub row_filter: RowFilter,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_policy: Option<ValuePolicy>,
    /// The answers that value reuse may find, newest first (see `Answers`).
    /// Computed rows are stored under the first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<Hash>,
    /// Permit exact reuse of complete SQL key partitions on this worker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sql_partitions: bool,
}

/// Permission to reuse exact values at one pure executable version. Absence of
/// a policy disables hashing, probing and filling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValuePolicy {
    pub probe: ValueMode,
    pub fill: ValueMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValueMode {
    Auto,
    Off,
    Force,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkKind {
    /// The one block of a table that is known in full.
    Chunk {
        key: Hash,
        rows: u64,
    },
    /// Ordered driving tables. The run owner resolves their blocks into units.
    Blocks(Vec<Hash>),
    Dynamic,
    Source,
    Bucketed,
    Loop,
    Actor(ActorId),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum WorkVolume {
    Exact { chunks: u64, rows_upper_bound: u64 },
    Dynamic { blocked_by: Vec<NodeId> },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaskSpec {
    #[default]
    None,
    /// Known positions, by reference. Never a list of rows.
    Pages(WorkIndex),
    /// Apply in statement order. The last matching action wins for each row.
    PushdownSql(Vec<SliceAction>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SliceAction {
    Refresh(String),
    Unrefresh(String),
    Port {
        port: PortId,
        predicate: String,
        fields: Map<String, usize>,
        undo: bool,
    },
    /// Unlike WHERE TRUE, this reaches parents with no visible children.
    Whole {
        undo: bool,
    },
}

impl SliceAction {
    pub fn predicate(&self) -> Option<(&str, &str)> {
        match self {
            Self::Refresh(sql) | Self::Unrefresh(sql) => Some(("", sql)),
            Self::Port { port, predicate, .. } => Some((port, predicate)),
            Self::Whole { .. } => None,
        }
    }

    pub fn undo(&self) -> bool {
        matches!(self, Self::Unrefresh(_) | Self::Port { undo: true, .. } | Self::Whole { undo: true })
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RowFilter {
    #[default]
    All,
    OnlyFailedRows,
    RetrySql {
        predicate: String,
        only_errors: bool,
    },
    Map(Box<RetryMap>),
}

/// A retry predicate bound to a single failed assignment. Only failed ordinals
/// have diagnostics and may be selected at execution time.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryMap {
    pub job: String,
    pub predicate: String,
    pub columns: Map<SlotKey, Field>,
    pub failures: Map<u64, (String, String)>,
}
