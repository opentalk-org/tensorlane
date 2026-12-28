//! Immutable, logical facts exchanged between the planner and store.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod answers;
mod coverage;
mod failed;
mod inline;
mod patched;
mod projection;
mod value;
pub use answers::Answers;
pub use coverage::ParentCoverage;
pub use failed::{FailedAssignment, SavedPart, SavedPrefix, SavedRows};
pub use patched::Patched;
use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Set};
use tl_graph::{InvocationScope, NodeId, OpKind, OpNode, OutputDelivery, PortId, Schema, TargetPort};
use tl_run::{CommitId, RunId, StoreId};
use tl_work::{Coverage, TelemetrySnapshot, WorkIndex};
pub use {projection::Projection, value::value_key};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalSource {
    pub schema_hash: Hash,
    pub format: String,
    pub uri: String,
}

/// A logical result page. The domain covers membership and observable order.
/// The content digest covers the entire visible table, including overlays.
/// Empty columns indicate that only a conservative whole-table root is known.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRoot {
    pub content: Hash,
    pub domain: Hash,
    /// Ordered row identities when aligned tuple ports have their own keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_ids: Option<Hash>,
    pub columns: Vec<Hash>,
    pub rows: u64,
    pub blocks: u64,
    /// Namespace-free membership: with `columns`, the values (empty: unknown).
    #[serde(default, skip_serializing_if = "Hash::is_empty")]
    pub shape: Hash,
}

/// One sealed execution, including *every* output, even empty alternatives.
/// The catalog checks retention, authorization and origin grants under the
/// probe fence. A missing available port can still contribute its logical root.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Completion {
    pub execution: Hash,
    pub dependencies: Hash,
    pub coverage: Coverage,
    pub ports: Map<PortId, TableRoot>,
    pub available: Set<PortId>,
    /// Base rows or parent ranges are pinned underneath visible replacements.
    pub overrides: bool,
    pub generation: u64,
    /// Catalog epoch at which availability and permissions were revalidated.
    pub checked_epoch: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Changes {
    pub previous: Hash,
    pub current: Hash,
    pub selection: WorkIndex,
    /// Optional narrower positions indexed by sorted changed field ordinals.
    /// Omission always leaves the aggregate selection valid.
    #[serde(with = "patched::pairs")]
    pub columns: Map<Vec<usize>, WorkIndex>,
}

/// Verified against the catalog fence. Retain the failed execution separately
/// from the successful base and bind the actual executable even under KEEP.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Recovery {
    pub lineage: NodeId,
    pub executable: Hash,
    pub dependencies: Hash,
    pub execution: Hash,
    pub remaining: WorkIndex,
    pub checked_epoch: u64,
}

#[derive(Clone, Debug)]
pub struct Pinned {
    pub commit: CommitId,
    pub proof: Completion,
    pub schemas: Map<PortId, Schema>,
}

/// Actual replay facts, scoped to this probe. Each sample is a version root
/// over the invocations of one latest() slot, never a worker-local index.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observations {
    /// Versions read by sources declared inside an iteration body.
    pub files: Map<NodeId, Hash>,
    pub order: Option<Hash>,
    pub samples: Map<String, Hash>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Origin {
    pub store: StoreId,
    pub commit: CommitId,
}

/// Pinned producer of a historical projection. Sites identify occurrences
/// within this exact Git revision, independently of anonymous lineage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalInput {
    pub source: TargetPort,
    pub commit: CommitId,
    pub reference: String,
    pub sites: Set<u64>,
}

/// One metadata request. The catalog resolves the selected roots and sparse
/// exceptions under one read fence. No lists of physical artifacts cross it.
#[derive(Default, Debug)]
pub struct ProbeSpec {
    pub groupings: Map<NodeId, Set<Vec<usize>>>,
    pub binding: Hash,
    /// Resolve original input versions and recorded replay facts under this run.
    pub retry: Option<RunId>,
    pub retry_ops: Map<NodeId, Hash>,
    pub roots: Map<NodeId, Hash>,
    pub columns: Map<NodeId, Map<PortId, Set<usize>>>,
    pub targets: Vec<TargetPort>,
    pub external: Map<NodeId, ExternalSource>,
    /// Schema needed to derive the canonical empty root on first use.
    pub editable: Map<NodeId, Schema>,
    pub versions: Map<NodeId, (TargetPort, String)>,
    pub nodes: Set<NodeId>,
}

/// Ordered grouping ordinals and sorted projected fields, including the keys.
pub type GroupProjection = (Vec<usize>, Vec<usize>);

#[derive(Clone, Default, Debug)]
pub struct ProbeResult {
    /// Source versions immediately preceding a persisted edit. The current
    /// manifest already names the edited source.
    pub previous_sources: Map<NodeId, TableRoot>,
    /// Changed key buckets, indexed by source and ordered grouping ordinals.
    pub buckets: Map<NodeId, Map<Vec<usize>, WorkIndex>>,
    /// Narrower buckets by ordered grouping ordinals and sorted projected fields.
    pub projected_buckets: Map<NodeId, Map<GroupProjection, WorkIndex>>,
    pub binding: Hash,
    pub epoch: u64,
    pub sources: Map<NodeId, TableRoot>,
    /// Verified external versions whose row counts require a worker scan.
    pub external_versions: Map<NodeId, Hash>,
    pub certificates: Map<NodeId, Completion>,
    /// What a whole REFRESH replaced where rows can not be undone in part.
    pub replaced: Map<NodeId, Completion>,
    /// Results whose last rows came from code that KEEP maps to the original.
    pub continued: Set<NodeId>,
    /// Complete assignments of a failed run, independent of the original seed.
    pub accepted: Map<NodeId, Completion>,
    /// What an accepted result changed in the seed's result, where known.
    pub patched: Map<NodeId, Patched>,
    pub changes: Map<NodeId, Changes>,
    /// Earlier projected baselines and cumulative position proofs by consumer.
    pub accumulated: Map<NodeId, (NodeId, TableRoot, WorkIndex)>,
    /// Earlier projected baselines and cumulative key buckets by consumer.
    pub accumulated_buckets: Map<NodeId, (NodeId, TableRoot, WorkIndex)>,
    /// Proven source prefix and its disjoint tail of new positions.
    pub appends: Map<NodeId, Changes>,
    pub observations: Map<NodeId, Observations>,
    pub recovered: Map<NodeId, Recovery>,
    pub versions: Map<NodeId, Pinned>,
}
/// Roots pinned outside the catalog, including immutable external versions.
pub type InputSnapshots = Map<NodeId, TableRoot>;

/// Borrow the manifest fields inspected by the planner. The run journal,
/// Git provenance, blob inventory, metrics and storage policy stay with the owner.
///
/// ```compile_fail,E0609
/// fn revision(base: tl_catalog::BaseSnapshot<'_>) {
///     let _ = base.git;
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct BaseSnapshot<'a> {
    pub id: &'a CommitId,
    /// Store, authority, principal and grants at the read fence.
    pub authorization: &'a str,
    /// Expected destination head. A new branch has no head, even with --from.
    pub destination: Option<&'a CommitId>,
    /// Changes on every move, including delete and creation of an absent ref.
    pub generation: u64,
    pub owner_term: u64,
    pub nodes: &'a Map<NodeId, ResolvedNode>,
    pub ops: &'a Map<NodeId, Hash>,
    pub keep_map: &'a KeepMap,
    /// The newest marks of each refreshed executable, for its calls without an
    /// earlier result here: another definition above a call makes it a new one.
    pub answers: &'a Map<Hash, Vec<Hash>>,
    /// Optional read-only dependency snapshots, keyed by their local graph IDs.
    pub imports: Option<&'a Map<NodeId, ResolvedNode>>,
}

pub use tl_run::CostPricing;

/// Store-owner authorization scoped to an exact executable hash and runtime.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OperationPolicy {
    pub runtime: tl_graph::Runtime,
    pub retention: Option<CostPricing>,
    pub reuse: Option<tl_work::ValuePolicy>,
}

impl Pricing {
    pub fn policy(&self, node: &OpNode) -> Option<&OperationPolicy> {
        let OpKind::Compute { runtime, .. } = &node.kind else { return None };
        self.policies.get(&node.op_hash).filter(|p| p.runtime == *runtime)
    }

    pub fn retention(&self, node: &OpNode) -> Option<&CostPricing> {
        self.policy(node).and_then(|op| op.retention.as_ref()).or(self.store_pricing.as_ref())
    }
}

#[derive(Default, Debug)]
pub struct Pricing {
    pub retry_drops: Option<Map<NodeId, Hash>>,
    pub policies: std::sync::Arc<Map<Hash, OperationPolicy>>,
    pub store_pricing: Option<CostPricing>,
    pub history: Map<Hash, TelemetrySnapshot>,
    pub cross_region: Vec<String>,
}

pub type KeepMap = Map<Hash, Hash>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedTable {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<Hash>,
    pub root: Option<TableRoot>,
    pub schema: Schema,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedGraph {
    pub nodes: Map<NodeId, ResolvedNode>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolvedNode {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<HistoricalInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
    pub canonical_op_hash: Hash,
    pub lineage_hash: Hash,
    pub snapshot_hash: Hash,
    /// Shared immutable execution page. Absent for predicted outputs.
    pub execution: Option<Hash>,
    /// The actor states behind an imported call, which later calls of the
    /// same actors depend on. Its execution also names the upstream commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actors: Option<Hash>,
    pub overrides: bool,
    /// Whose stored answers a later run of this branch may reuse.
    #[serde(default, skip_serializing_if = "Answers::is_plain")]
    pub answers: Answers,
    pub state: NodePlanState,
    pub tables: Map<PortId, ResolvedTable>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodePlanState {
    Cached,
    Completed,
    #[default]
    New,
    Partial(Vec<Reason>),
    Stale(Vec<Reason>),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

impl TableRoot {
    /// A map or SQL projection must inherit its driver's IDs. Different
    /// tuple ports can be positionally aligned while carrying distinct IDs.
    pub fn same_rows(&self, other: &Self) -> bool {
        self.rows == other.rows && self.domain == other.domain && self.row_ids == other.row_ids
    }

    pub fn valid(&self, width: usize) -> bool {
        !self.content.is_empty()
            && !self.domain.is_empty()
            && self.row_ids.as_ref().is_none_or(|ids| !ids.is_empty())
            && (self.rows == 0 || self.blocks > 0)
            && (self.columns.is_empty()
                || (self.columns.len() == width && self.columns.iter().all(|h| !h.is_empty())))
    }
}

impl Completion {
    /// Historical results retain the proof for all siblings even when only
    /// the selected port's data remains available.
    pub fn sealed(&self) -> bool {
        self.generation > 0
            && !self.execution.is_empty()
            && !self.dependencies.is_empty()
            && !self.ports.is_empty()
            && self.coverage.sealed()
            && self.available.iter().all(|port| self.ports.contains_key(port))
    }

    pub fn matches(&self, op: &OpNode) -> bool {
        if !self.sealed()
            || self.ports.keys().ne(op.outputs.keys())
            || self.ports.iter().any(|(port, root)| !root.valid(op.outputs[port].len()))
            || !self.coverage.matches(op, self.ports.values().map(|r| r.rows))
        {
            return false;
        }
        let OpKind::Compute { call, .. } = &op.kind else { return true };
        if let InvocationScope::Ranks { count, .. } = call.scope
            && self.coverage.scopes != u64::from(count)
        {
            return false;
        }
        let mut roots = self.ports.values();
        let Some(first) = roots.next() else { return false };
        op.routes_alternatives()
            || call.output == OutputDelivery::Independent
            || roots.all(|r| r.domain == first.domain)
    }
}
