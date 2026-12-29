//! Pinned admission hashes and stages for the sealed handoff.
#[path = "snapshot.rs"]
pub mod snapshot;
use snapshot::{INPUT, MAP, OUTPUT, SOURCE};
use tl_core::Map;
use tl_graph::{LineageId, NodeId, TargetPort};
use tl_plan::PlanRequest;
use tl_plan::{NodePlanState, Reason, ResolvedNode};
use tl_types::{StageWork, WorkKind, WorkVolume};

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
        answers: Vec::new(),
        sql_partitions: false,
        node_id: LineageId(id.into()),
        canonical_op_hash: hash.into(),
        work,
        volume: WorkVolume::Exact { chunks: 1, rows_upper_bound: 2 },
        mask: Default::default(),
        row_filter: Default::default(),
    }
}

/// A pure row map reuses equal values automatically (docs/storage.md).
fn map(work: WorkKind) -> StageWork {
    let auto = tl_types::ValuePolicy { probe: tl_types::ValueMode::Auto, fill: tl_types::ValueMode::Auto };
    StageWork { value_policy: Some(auto), ..stage(OUTPUT, MAP, work) }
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
                map(WorkKind::Chunk { key: INPUT.into(), rows: 2 }),
            ],
            hash: "c538480d65494ecf1d46da78b8b245d9238c572e8a487d0262a1a59c3427d1ca",
        },
        Case {
            id: "base-1",
            nodes: snapshot::nodes(false),
            states: states(Cached, Cached),
            stages: vec![],
            hash: "328897c9719241d518160cca247d603cfb8c8a87d55e6a831b5cc0f87949c50e",
        },
        Case {
            id: "base-2",
            nodes: snapshot::nodes(true),
            states: states(Cached, Partial(vec![Reason::PriorFailures])),
            stages: vec![map(WorkKind::Blocks(vec![snapshot::ROWS.into()]))],
            hash: "b7c6721e36f1a9b2e057c505fcf8df199c3b929869380190b571c4443de91a02",
        },
    ]
}
