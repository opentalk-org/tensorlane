//! What a commit records for each node, and what a plan predicts for it.
use tl_core::{Hash, Map, Set, digest};
use tl_graph::{NodeId, PortId, Schema, TargetPort};
use tl_run::{CommitId, StoreId};

use tl_types::{Answers, TableHandle};

/// Upstream store and commit of an imported node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImportOrigin {
    pub store: StoreId,
    pub commit: CommitId,
}

impl ImportOrigin {
    /// A mounted snapshot never serves as evidence of local execution.
    pub fn snapshot(&self, id: &NodeId, ports: &Map<PortId, TableHandle>) -> Hash {
        let header = [&self.store.0, &self.commit, &id.0];
        digest("import", header.into_iter().chain(ports.iter().flat_map(|(p, r)| [p, &r.content])))
    }
}

/// Pinned producer of a historical projection. Sites identify occurrences
/// within this exact Git revision, independently of anonymous lineage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalInput {
    pub source: TargetPort,
    pub commit: CommitId,
    pub reference: String,
    pub sites: Set<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct ResolvedTable {
    /// Observed arrival order, where a reader depends on it.
    pub ready: Option<Hash>,
    pub root: Option<TableHandle>,
    pub schema: Schema,
}

#[derive(Clone, Debug, Default)]
pub struct ResolvedGraph {
    pub nodes: Map<NodeId, ResolvedNode>,
}

#[derive(Clone, Debug, Default)]
pub struct ResolvedNode {
    pub version: Option<HistoricalInput>,
    pub origin: Option<ImportOrigin>,
    /// The executable whose results these are, after KEEP.
    pub canonical_op_hash: Hash,
    /// The input versions that the result depends on.
    pub snapshot_hash: Hash,
    /// The execution that produced the tables. Absent for predicted outputs.
    pub execution: Option<Hash>,
    /// The actor states behind an imported call, which later calls of the
    /// same actors depend on. Its execution also names the upstream commit.
    pub actors: Option<Hash>,
    /// Base rows or parent ranges are pinned underneath visible replacements.
    pub overrides: bool,
    /// Whose stored answers a later run of this branch may reuse.
    pub answers: Answers,
    pub state: NodePlanState,
    pub tables: Map<PortId, ResolvedTable>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum NodePlanState {
    Cached,
    Completed,
    #[default]
    New,
    Partial(Vec<Reason>),
    Stale(Vec<Reason>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    OpCodeChanged,
    ArgsOrSqlChanged,
    UpstreamChanged,
    NewInputChunks,
    RefreshSlice,
    PriorFailures,
    NonDeterministicActor,
    VolatileSql,
    Evicted,
    RuntimeSecret,
}
