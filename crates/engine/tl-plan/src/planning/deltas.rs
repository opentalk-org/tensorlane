//! What a stage with open inputs needs from the probe, to select its changed rows once the last of them seals.
use tl_core::{Map, Set};
use tl_graph::{DesiredGraph, NodeId};
use tl_types::{StageWork, TableChanges, TableHandle, WorkIndex, WorkVolume};

use crate::{Accumulated, GroupProjection, ProbeResult};

#[derive(Clone, Debug, Default)]
pub(super) struct Deltas {
    pub previous_sources: Map<NodeId, TableHandle>,
    pub changes: Map<NodeId, TableChanges>,
    pub accumulated: Map<NodeId, Accumulated>,
    pub accumulated_buckets: Map<NodeId, Accumulated>,
    pub buckets: Map<NodeId, Map<Vec<usize>, WorkIndex>>,
    pub projected_buckets: Map<NodeId, Map<GroupProjection, WorkIndex>>,
}

impl Deltas {
    pub fn of(stages: &[StageWork], graph: &DesiredGraph, probe: &ProbeResult) -> Self {
        fn copy<T: Clone>(from: &Map<NodeId, T>, ids: &Set<&NodeId>) -> Map<NodeId, T> {
            ids.iter().filter_map(|&id| Some((id.clone(), from.get(id)?.clone()))).collect()
        }
        let open = |stage: &&StageWork| matches!(stage.volume, WorkVolume::Dynamic { .. });
        let readers: Set<_> = stages.iter().filter(open).map(|stage| &stage.node_id).collect();
        let parents: Set<_> =
            readers.iter().flat_map(|id| graph.nodes[*id].inputs.values()).map(|input| &input.node).collect();
        Self {
            previous_sources: copy(&probe.previous_sources, &parents),
            changes: copy(&probe.changes, &parents),
            accumulated: copy(&probe.accumulated, &readers),
            accumulated_buckets: copy(&probe.accumulated_buckets, &readers),
            buckets: copy(&probe.buckets, &parents),
            projected_buckets: copy(&probe.projected_buckets, &parents),
        }
    }
}
