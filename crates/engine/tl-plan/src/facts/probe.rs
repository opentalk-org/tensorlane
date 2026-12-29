//! The single metadata probe between the two pure planning steps.
use tl_core::{Hash, Map, Set};
use tl_graph::{NodeId, PortId, Schema, TargetPort};
use tl_run::{CommitId, RunId};

use tl_types::{
    CasToken, CompletionProof, KeepMap, Observations, TableChanges, TableHandle, UnitKey, WorkIndex,
};

use super::ResolvedNode;

/// Versions pinned outside the store, including immutable external files.
pub type InputSnapshots = Map<NodeId, TableHandle>;
/// Ordered grouping ordinals and sorted projected fields, including the keys.
pub type GroupProjection = (Vec<usize>, Vec<usize>);
/// An edited source, its version that one consumer read, and everything that
/// changed since.
pub type Accumulated = (NodeId, TableHandle, WorkIndex);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalSource {
    pub schema_hash: Hash,
    pub format: String,
    pub uri: String,
}

/// The parts of one commit that planning reads, borrowed for its duration.
#[derive(Clone, Copy, Debug)]
pub struct BaseSnapshot<'a> {
    pub id: &'a CommitId,
    /// Expected destination head. A new branch has no head, even with `--from`.
    pub destination: Option<&'a CommitId>,
    /// Generation of the destination ref. It changes on every move, including
    /// delete and creation of an absent ref.
    pub generation: u64,
    pub nodes: &'a Map<NodeId, ResolvedNode>,
    /// The executables that produced the results, where KEEP hides them.
    pub ops: &'a Map<NodeId, Hash>,
    pub keep_map: &'a KeepMap,
    /// The newest marks of each refreshed executable, for its calls without an
    /// earlier result here: another definition above a call makes it a new one.
    pub answers: &'a Map<Hash, Vec<Hash>>,
    /// Optional read-only dependency snapshots, keyed by their local graph IDs.
    pub imports: Option<&'a Map<NodeId, ResolvedNode>>,
}

/// One batched metadata request. It names logical versions, never physical objects.
#[derive(Debug, Default)]
pub struct ProbeSpec {
    pub binding: Hash,
    pub nodes: Set<NodeId>,
    pub targets: Vec<TargetPort>,
    /// Cache keys of the selected results that the base records.
    pub units: Map<NodeId, UnitKey>,
    pub columns: Map<NodeId, Map<PortId, Set<usize>>>,
    pub groupings: Map<NodeId, Set<Vec<usize>>>,
    /// Resolve original input versions and recorded replay facts under this run.
    pub retry: Option<RunId>,
    pub retry_ops: Map<NodeId, Hash>,
    pub external: Map<NodeId, ExternalSource>,
    /// Schema needed to derive the canonical empty version on first use.
    pub editable: Map<NodeId, Schema>,
    pub versions: Map<NodeId, (TargetPort, String)>,
}

/// A historical table with the proof of all its siblings.
#[derive(Clone, Debug)]
pub struct Pinned {
    pub commit: CommitId,
    pub proof: CompletionProof,
    pub schemas: Map<PortId, Schema>,
}

/// The unfinished part of a failed execution, kept apart from the successful
/// base. It binds the actual executable, even under KEEP.
#[derive(Clone, Debug)]
pub struct Recovery {
    pub lineage: NodeId,
    pub executable: Hash,
    pub dependencies: Hash,
    pub execution: Hash,
    pub remaining: WorkIndex,
    pub checked_epoch: u64,
}

/// An accepted result that replaced only some rows of `before`.
#[derive(Clone, Debug)]
pub struct Patched {
    /// Execution of the patched result.
    pub before: Hash,
    /// The rows an edit selected. A refresh selects by predicate and has only
    /// its exact changes.
    pub mask: Option<WorkIndex>,
    /// Exact changed positions, where the writer compared the values.
    pub changes: Map<PortId, TableChanges>,
}

#[derive(Clone, Debug, Default)]
pub struct ProbeResult {
    pub binding: Hash,
    /// Reclamation epoch under which every fact was read.
    pub epoch: u64,
    pub sources: Map<NodeId, TableHandle>,
    /// Source versions immediately preceding a persisted edit. The current
    /// commit already names the edited source.
    pub previous_sources: Map<NodeId, TableHandle>,
    /// Verified external versions whose row counts require a worker scan.
    pub external_versions: Map<NodeId, Hash>,
    /// Object versions of external files by URI, checked again at publication.
    pub external_etags: Map<String, CasToken>,
    pub certificates: Map<NodeId, CompletionProof>,
    /// What a whole REFRESH replaced where rows can not be undone in part.
    pub replaced: Map<NodeId, CompletionProof>,
    /// Results whose last rows came from code that KEEP maps to the original.
    pub continued: Set<NodeId>,
    /// Complete assignments of a failed run, independent of the original seed.
    pub accepted: Map<NodeId, CompletionProof>,
    /// What an accepted result changed in the seed's result, where known.
    pub patched: Map<NodeId, Patched>,
    pub recovered: Map<NodeId, Recovery>,
    pub changes: Map<NodeId, TableChanges>,
    /// Proven source prefix and its disjoint tail of new positions.
    pub appends: Map<NodeId, TableChanges>,
    /// Changed key buckets, indexed by source and ordered grouping ordinals.
    pub buckets: Map<NodeId, Map<Vec<usize>, WorkIndex>>,
    /// Narrower buckets by ordered grouping ordinals and sorted projected fields.
    pub projected_buckets: Map<NodeId, Map<GroupProjection, WorkIndex>>,
    /// Earlier projected baselines and cumulative position proofs by consumer.
    pub accumulated: Map<NodeId, Accumulated>,
    /// Earlier projected baselines and cumulative key buckets by consumer.
    pub accumulated_buckets: Map<NodeId, Accumulated>,
    pub observations: Map<NodeId, Observations>,
    pub versions: Map<NodeId, Pinned>,
}
