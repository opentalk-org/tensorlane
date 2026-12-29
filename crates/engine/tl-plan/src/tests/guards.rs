//! A plan refuses work whose admitted facts no longer hold.
use super::audio::{clips, plan, source};
use super::edits::{chain, delta, edited, finish};
use super::support::Base;
use crate::NodePlanState;
use tl_core::{Error, Result};
use tl_types::{MaskSpec, RowFilter, ValueMode, ValuePolicy, WorkKind};

#[test]
fn retained_row_streams_wait_for_reuse_selection_and_retry_constraints() -> Result<()> {
    let (req, input, ids) = chain();
    let facts = source(&input, "original", "audio", "label");
    let mut p = plan(&req, &Base::default(), facts)?;
    assert!(p.stream_stage(1).is_some());
    p.stages[1].value_policy = Some(ValuePolicy { probe: ValueMode::Force, fill: ValueMode::Force });
    // Value reuse streams fresh rows as they are emitted (docs: deliver values immediately).
    assert!(p.stream_stage(1).is_some());
    p.stages[1].value_policy = None;
    p.stages[1].row_filter = RowFilter::OnlyFailedRows;
    assert!(p.stream_stage(1).is_none());
    p.stages[1].row_filter = RowFilter::All;
    p.stages[1].mask = MaskSpec::Pages(delta("old", "new", 1).selection);
    assert!(p.stream_stage(1).is_none());
    let (base, changed) = edited(&req, &input, &ids, 1)?;
    let mut p = plan(&req, &base, changed)?;
    assert!(p.reuse.contains_key(&ids[1]));
    assert!(p.stream_stage(1).is_none());
    let same = finish(&p, 0, &ids[0].0);
    assert!(p.complete_stage(same)?.is_empty());
    assert_eq!(p.resolved.nodes[&ids[1]].state, NodePlanState::Cached);
    Ok(())
}

#[test]
fn mismatched_driver_cannot_replace_the_admitted_domain() -> Result<()> {
    for field in ["rows", "blocks", "domain", "missing"] {
        let (req, input, _) = clips();
        let mut p = plan(&req, &Base::default(), source(&input, "admitted", "audio", "label"))?;
        assert!(p.assignment_stage(0).is_ok());
        let row = &p.graph.nodes[&p.stages[0].node_id].inputs["row"];
        let table = p.resolved.nodes.get_mut(&row.node).unwrap().tables.get_mut("").unwrap();
        let root = table.root.as_mut().unwrap();
        match field {
            "rows" => root.rows += 1,
            "blocks" => root.blocks += 1,
            "domain" => root.domain = "replacement".into(),
            _ => table.root = None,
        }
        assert!(matches!(p.assignment_stage(0), Err(Error::PlanStale)), "accepted wrong {field}");
    }
    Ok(())
}

#[test]
fn an_actor_has_no_unit_key() -> Result<()> {
    let (req, input, _) = clips();
    let mut p = plan(&req, &Base::default(), source(&input, "a", "pcm", "label"))?;
    p.stages[0].work = WorkKind::Actor("counter".into());
    assert_eq!(p.unit_key(0)?, None);
    assert_eq!(p.unit_key(1).unwrap_err(), Error::PlanStale);
    Ok(())
}
