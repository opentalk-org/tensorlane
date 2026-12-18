//! Pinned admission hashes and stages for the catalog handoff, shared with the owner.
#[path = "../../../tl-catalog/tests/support/snapshot.rs"]
mod snapshot;
use snapshot::{INPUT, MAP, OUTPUT, SOURCE};
use tl_catalog::{NodePlanState, Reason, ResolvedNode};
use tl_core::Map;
use tl_graph::{LineageId, NodeId, TargetPort};
use tl_plan::PlanRequest;
use tl_work::{StageWork, WorkKind, WorkVolume};

pub const EPOCH: u64 = 3;

pub struct Case {
    pub id: &'static str,
    pub nodes: Map<NodeId, ResolvedNode>,
    pub states: Map<NodeId, NodePlanState>,
    pub stages: Vec<StageWork>,
    pub hash: &'static str,
}

pub fn request() -> PlanRequest {
    PlanRequest {
        graph: snapshot::graph(),
        targets: vec![TargetPort { node: LineageId(OUTPUT.into()), port: None }],
        ..Default::default()
    }
}

fn stage(id: &str, hash: &str, work: WorkKind) -> StageWork {
    StageWork {
        value_policy: None,
        node_id: LineageId(id.into()),
        lineage_hash: id.into(),
        canonical_op_hash: hash.into(),
        work,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 },
        mask: Default::default(),
        row_filter: Default::default(),
        checkpoints: Map::new(),
    }
}

pub fn cases() -> [Case; 3] {
    use NodePlanState::{Cached, New, Partial};
    let states = |a, b| Map::from([(LineageId(INPUT.into()), a), (LineageId(OUTPUT.into()), b)]);
    [
        Case {
            id: "",
            nodes: Map::new(),
            states: states(New, New),
            stages: vec![
                stage(INPUT, SOURCE, WorkKind::Source),
                stage(OUTPUT, MAP, WorkKind::Chunked(vec![snapshot::chunk()])),
            ],
            hash: "993d6beb515ea119322486e77176c6aec8e532cb6c19de2b96d7726fced02f06",
        },
        Case {
            id: "base-1",
            nodes: snapshot::nodes(false),
            states: states(Cached, Cached),
            stages: vec![],
            hash: "ad537c4d007c4f66f8dd406e0eee1b77641dab1eec7e9ed74b3c648959a731f3",
        },
        Case {
            id: "base-2",
            nodes: snapshot::nodes(true),
            states: states(Cached, Partial(vec![Reason::PriorFailures])),
            stages: vec![stage(OUTPUT, MAP, WorkKind::Blocks(vec![snapshot::ROWS.into()]))],
            hash: "ff1bdf99aefae99593c09473aa3dacb9a4f9846715e7d2634522359bcc945e14",
        },
    ]
}
