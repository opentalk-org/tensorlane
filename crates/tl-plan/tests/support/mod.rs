use tl_core::{Hash, Map};
use tl_graph::NodeId;
use tl_plan::{BaseSnapshot, KeepMap, ResolvedNode};
use tl_run::CommitId;

#[derive(Default, serde::Deserialize)]
pub struct Base {
    pub id: CommitId,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub ops: Map<NodeId, Hash>,
    pub keep_map: KeepMap,
}

impl<'a> From<&'a Base> for BaseSnapshot<'a> {
    fn from(m: &'a Base) -> Self {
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
