use tl_core::{Hash, Map};
use tl_graph::NodeId;
use tl_plan::{BaseSnapshot, ResolvedNode};
use tl_run::CommitId;
use tl_types::KeepMap;

#[derive(Default)]
pub struct Base {
    pub id: CommitId,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub ops: Map<NodeId, Hash>,
    pub keep_map: KeepMap,
    pub answers: Map<Hash, Vec<Hash>>,
}

impl<'a> From<&'a Base> for BaseSnapshot<'a> {
    fn from(m: &'a Base) -> Self {
        Self {
            id: &m.id,
            destination: (!m.id.is_empty()).then_some(&m.id),
            generation: 0,
            nodes: &m.nodes,
            ops: &m.ops,
            keep_map: &m.keep_map,
            answers: &m.answers,
            imports: None,
        }
    }
}
