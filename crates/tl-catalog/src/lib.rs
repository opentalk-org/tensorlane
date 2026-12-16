//! Logical catalog values shared across planning, queries and publication.
//! Only the read-only planning interface is defined here. No provider implementations.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_core::{Hash, Map, Result, Set};
use tl_graph::{LineageId, NodeId, SourceMap, TargetPort};
use tl_run::{ArtifactId, CommitId, GitRun, RunId, StoreId};
use tl_work::{
    BaseSnapshot, InputSnapshots, KeepMap, Pricing, ProbeResult, ProbeSpec, ResolvedGraph, ResolvedNode,
    TelemetrySnapshot,
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CommitManifest {
    pub blob_overflow: Option<ArtifactId>,
    pub id: CommitId,
    pub parent: Option<CommitId>,
    pub branch: String,
    pub created_at: u64,
    #[serde(flatten)]
    pub git: GitRun,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub targets: Vec<TargetPort>,
    pub keep_map: KeepMap,
    pub origin_stores: Map<Hash, CommitId>,
    pub blob_refs: Set<ArtifactId>,
    pub eviction_epoch: u64,
    pub ops: Map<NodeId, Hash>,
    pub metrics: Map<NodeId, TelemetrySnapshot>,
    pub segments: Vec<ArtifactId>,
    pub status: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefEntry {
    pub commit: CommitId,
    pub updated_at: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PinEntry {
    pub id: String,
    pub path: String,
    pub commit: CommitId,
    pub lineage: Option<LineageId>,
    pub snapshot_hash: Option<Hash>,
    pub objects: Set<ArtifactId>,
    pub created_at: u64,
}

impl<'a> From<&'a CommitManifest> for BaseSnapshot<'a> {
    fn from(m: &'a CommitManifest) -> Self {
        Self {
            id: &m.id,
            destination: (!m.id.is_empty()).then_some(&m.id),
            nodes: &m.nodes,
            ops: &m.ops,
            keep_map: &m.keep_map,
            imports: None,
        }
    }
}

/// One immutable view of the selected base. A branch seeded with --from
/// can have a base commit even when its destination head does not yet exist.
pub struct PlanningBase {
    pub manifest: Arc<CommitManifest>,
    pub destination: Option<CommitId>,
    pub imports: Map<NodeId, ResolvedNode>,
    pub pricing: Pricing,
}

impl PlanningBase {
    pub fn snapshot(&self) -> BaseSnapshot<'_> {
        BaseSnapshot {
            destination: self.destination.as_ref(),
            imports: Some(&self.imports),
            ..self.manifest.as_ref().into()
        }
    }
}

/// The owning store of a catalog, reader or maintenance handle. The coordinator
/// checks this identity against the authorized project before any I/O.
pub trait Scoped {
    fn store(&self) -> &StoreId;
}

/// Read-only metadata access. The store can share an existing snapshot.
/// One probe covers all selected units, recovery, versions and external inputs.
pub trait Catalog: Scoped + Sync {
    fn base(
        &self,
        branch: &str,
        from: Option<&str>,
        retry: Option<&RunId>,
    ) -> impl Future<Output = Result<PlanningBase>> + Send;
    fn probe(
        &self,
        base: &PlanningBase,
        spec: &ProbeSpec,
    ) -> impl Future<Output = Result<(ProbeResult, InputSnapshots)>> + Send;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub branch: String,
    pub expected: Option<CommitId>,
    pub eviction_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Publication {
    Advanced(CommitId),
    FailedRef { run: RunId, commit: CommitId, head_changed: bool },
}

pub enum RefEdit {
    Branch { name: String, from: CommitId },
    Reset { head: Head, to: CommitId },
    Delete { head: Head },
    Pin(PinEntry),
    Unpin(String),
}

#[derive(Clone, Debug)]
pub struct Transfer {
    pub remote: StoreId,
    pub reference: String,
    pub commit: CommitId,
    pub missing: Set<ArtifactId>,
}

pub enum Edit<Batch> {
    Append(Batch),
    Upsert(Batch),
    DeleteKeys(Batch),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

#[derive(Clone, Debug, Default)]
pub struct Parameters {
    pub positional: Vec<Scalar>,
    pub named: Map<String, Scalar>,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub statement: String,
    pub parameters: Parameters,
}

/// Names are ephemeral. One binding per immutable version, including
/// cross-branch queries. No complete source repository crosses this boundary.
pub struct CatalogView<'a> {
    pub store: &'a StoreId,
    pub commit: &'a CommitId,
    pub graph: &'a ResolvedGraph,
    pub names: &'a SourceMap,
}
