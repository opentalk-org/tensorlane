use tl_catalog::{BaseSnapshot, KeepMap, ResolvedNode};
use tl_core::{Hash, Map};
use tl_graph::NodeId;
use tl_run::CommitId;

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
            authorization: "test",
            destination: (!m.id.is_empty()).then_some(&m.id),
            generation: 0,
            owner_term: 0,
            nodes: &m.nodes,
            ops: &m.ops,
            keep_map: &m.keep_map,
            answers: &m.answers,
            imports: None,
        }
    }
}
