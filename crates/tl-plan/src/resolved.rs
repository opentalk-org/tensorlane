use serde::{Deserialize, Serialize};
use tl_core::{Hash, Map, Set};
use tl_graph::{NodeId, PortId, Schema};
use tl_run::ArtifactId;
use tl_work::{BucketKey, CheckpointRef, ChunkVersion, UnitKey};
pub type ResolvedUnits = Map<(Option<PortId>, UnitKey), ArtifactId>;
mod pairs {
    use super::{Deserialize, ResolvedUnits};
    pub fn serialize<S: serde::Serializer>(m: &ResolvedUnits, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_seq(m.iter())
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        d: D,
    ) -> std::result::Result<ResolvedUnits, D::Error> {
        let items: Vec<_> = Deserialize::deserialize(d)?;
        let mut units = ResolvedUnits::new();
        for (key, artifact) in items {
            if units.insert(key, artifact).is_some() {
                return Err(serde::de::Error::custom("duplicate resolved unit"));
            }
        }
        Ok(units)
    }
}
pub type KeepMap = Map<Hash, Hash>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedTable {
    pub child_ranges: Map<Hash, (usize, usize)>,
    /// Original generator outputs, keyed by parent identity and bound input
    /// digest. An empty vector records a parent that yielded no children.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub base_children: Map<Hash, Vec<ChunkVersion>>,
    /// Once a generator range changes length, append replacements above
    /// every previously assigned position, including hidden base ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_position: Option<u64>,
    pub chunks: Vec<ChunkVersion>,
    pub schema: Schema,
    pub blob_refs: Set<ArtifactId>,
}
impl ResolvedTable {
    /// Only visible chunks participate in scans. Retention and availability
    /// checks also include the original children under active replacements.
    pub fn retained_chunks(&self) -> impl Iterator<Item = &ChunkVersion> {
        self.chunks.iter().chain(self.base_children.values().flatten())
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedGraph {
    pub nodes: Map<NodeId, ResolvedNode>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ResolvedNode {
    pub canonical_op_hash: Hash,
    pub lineage_hash: Hash,
    pub snapshot_hash: Hash,
    #[serde(with = "pairs")]
    pub ready: ResolvedUnits,
    pub state: NodePlanState,
    pub tables: Map<PortId, ResolvedTable>,
    pub checkpoints: Map<BucketKey, CheckpointRef>,
    pub incomplete: Set<Hash>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodePlanState {
    Cached,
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
    Evicted,
}
