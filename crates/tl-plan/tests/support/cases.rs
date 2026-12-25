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
        answers: Vec::new(),
        provenance: Default::default(),
        sql_partitions: false,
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

/// A pure row map reuses equal values automatically (docs/storage.md).
fn map(work: WorkKind) -> StageWork {
    let auto = tl_work::ValuePolicy { probe: tl_work::ValueMode::Auto, fill: tl_work::ValueMode::Auto };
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
                map(WorkKind::Chunked(vec![snapshot::chunk()])),
            ],
            hash: "8f4f4693b90091fc209d3db8827ce64e52b5aad96efb15f528f428d5a5242c3e",
        },
        Case {
            id: "base-1",
            nodes: snapshot::nodes(false),
            states: states(Cached, Cached),
            stages: vec![],
            hash: "06f101fe97fa0ebd36191b9509a5599c2e12c606df70fd87e742dcc03e17ba10",
        },
        Case {
            id: "base-2",
            nodes: snapshot::nodes(true),
            states: states(Cached, Partial(vec![Reason::PriorFailures])),
            stages: vec![map(WorkKind::Blocks(vec![snapshot::ROWS.into()]))],
            hash: "e736ae56e29caa99c71e312d09e84d8e7c7ca05ef406e805fbc684b3626c64a9",
        },
    ]
}
