//! What a commit knows about its tables besides their data: who computed them, and from what.
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Set};
use tl_graph::{NodeId, PortId, Schema};

use crate::handle::TableHandle;
use crate::proof::CompletionProof;
use crate::table::{TableRoot, TargetKey};

/// A stored result and what it was computed from.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeResult {
    pub proof: CompletionProof,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub tables: Map<PortId, TableRoot>,
    /// Children of each parent, by port: a table with one integer per parent, negative without a result.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub counts: Map<PortId, TableRoot>,
    /// How alternative ports take turns: a table with pairs of a port, by its place, and a number of rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routes: Option<TableRoot>,
    /// A table with one row: the actor states of this call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<TableRoot>,
}

impl NodeResult {
    fn tables_mut(&mut self) -> impl Iterator<Item = &mut TableRoot> {
        let tables = self.tables.values_mut().chain(self.counts.values_mut());
        tables.chain(self.routes.as_mut()).chain(self.journal.as_mut())
    }
}

/// What a failed call took and delivered. Another one that continues the run has to do the same first.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Emitted {
    /// Rows of each iterator argument that it took, and whether it saw the end.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub positions: Map<String, (u64, bool)>,
    /// Rows of each output that it delivered, and their digest.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub streams: Map<String, (u64, Hash)>,
}

/// Parents of a failed call.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gaps {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub messages: Vec<String>,
    /// Why the call failed as a whole, or its first message.
    pub message: String,
    /// The versions that its inputs had.
    pub dependencies: Hash,
    /// Nothing at all can be kept.
    pub whole: bool,
    /// More than calls that failed: a worker broke its contract, or the engine could not go on. The run counts
    /// as failed, whatever else it has.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fatal: bool,
    /// Known of an iterator call that failed as a whole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emitted: Option<Emitted>,
}

impl Gaps {
    /// Calls without a result. A failure that belongs to no call is none.
    pub fn failed_calls(&self) -> u64 {
        match self.rows.len() as u64 {
            0 => u64::from(!self.fatal),
            rows => rows,
        }
    }
}

/// Rows of one table version, whose IDs outlive changes of their positions.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowSource {
    /// Names the IDs.
    pub node: NodeId,
    pub rows: u64,
    /// The row index alone, for a table that can lose rows. All others count theirs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<TableRoot>,
}

/// A table version that a result was computed from.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Read {
    pub table: TableHandle,
    /// The row index alone, for a source, whose next version is an edit of this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<TableRoot>,
    /// All of it, for a grouped or windowed call, which the next run compares with what it reads then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<TableRoot>,
    /// The columns of `root`, which finds them by their number.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub schema: Schema,
}

/// How the rows of a result follow from those that its calls got.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum RowOrigin {
    /// No row belongs to a single other one.
    #[default]
    Own,
    /// Row by row the same ones, with other values.
    Same(RowSource),
    /// Each row has as many as `NodeResult::counts` says.
    Each(RowSource),
    /// Those of several tables, one table after another.
    Joined(Vec<RowSource>),
}

impl RowOrigin {
    fn sources_mut(&mut self) -> &mut [RowSource] {
        match self {
            Self::Own => &mut [],
            Self::Same(source) | Self::Each(source) => std::slice::from_mut(source),
            Self::Joined(sources) => sources,
        }
    }
}

/// A result that nobody keeps. A retry computes it again, and has to tell whether it is still the same.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Unkept {
    /// What names its rows for those that read them.
    pub version: Hash,
    /// The rows themselves. `None` if they were never together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Hash>,
}

/// What is known about the result of one operation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeState {
    /// The executable that computed the newest rows, and the one whose results they continue.
    pub op_hash: Hash,
    pub canonical: Hash,
    pub result: NodeResult,
    /// The result before the first active REFRESH. It leaves out a table whose newest version has an overlay,
    /// and thus still holds this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original: Option<Box<NodeResult>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gaps: Option<Gaps>,
    #[serde(default)]
    pub origin: RowOrigin,
    /// What its calls read. Later runs keep those that would read the same again.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub reads: Map<TargetKey, Read>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unkept: Option<Unkept>,
}

impl NodeState {
    pub fn is_stored(&self) -> bool {
        self.gaps.is_none() && self.result.proof.available.len() == self.result.proof.ports.len()
    }

    /// Every table version that this state refers to.
    pub fn tables_mut(&mut self) -> impl Iterator<Item = &mut TableRoot> {
        let results = std::iter::once(&mut self.result).chain(self.original.as_deref_mut());
        let origins = self.origin.sources_mut().iter_mut().filter_map(|source| source.index.as_mut());
        let reads = self.reads.values_mut().flat_map(|read| read.index.iter_mut().chain(&mut read.root));
        results.flat_map(NodeResult::tables_mut).chain(origins).chain(reads)
    }
}

/// The value behind `Commit::meta_extent`. A commit can be read without it, but nothing can tell then
/// whether its results are still current or which of its tables may be edited.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitMeta {
    /// Proofs of the results. In the commit of a failed run also those with gaps.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub nodes: Map<NodeId, NodeState>,
    /// Operations whose tables were computed, with or without a proof. All other tables are sources, which
    /// may be edited.
    #[serde(default, skip_serializing_if = "Set::is_empty")]
    pub computed: Set<NodeId>,
}

impl CommitMeta {
    /// Every table version that it refers to.
    pub fn tables_mut(&mut self) -> impl Iterator<Item = &mut TableRoot> {
        self.nodes.values_mut().flat_map(NodeState::tables_mut)
    }
}
