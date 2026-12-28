#[path = "../../../tl-graph/tests/support/cogroup.rs"]
mod groups;
use super::{Base, ComputeShape, OpKind, PlanRequest, Result, TargetPort, WorkKind, WorkVolume, plan};
#[test]
fn cogroup_volume_counts_each_domain_once() -> Result<()> {
    let (graph, id) = groups::cogroup(&[""]);
    let req = PlanRequest {
        graph,
        targets: vec![TargetPort { node: id.clone(), port: None }],
        ..Default::default()
    };
    let result = plan(req, &Base::default(), 0)?;
    assert!(matches!(
        result.stages.last().unwrap().volume,
        WorkVolume::Exact { chunks: 2, rows_upper_bound: 5 }
    ));
    assert!(matches!(result.stages.last().unwrap().work, WorkKind::Bucketed));
    Ok(())
}

#[test]
fn broadcast_preserves_side_input_work_and_excludes_its_volume() -> Result<()> {
    use tl_graph::{Arg, Delivery, InvocationScope};
    let (graph, id) = groups::cogroup(&[""]);
    let side = graph.nodes[&id].inputs["group:1"].node.clone();
    let mut req = PlanRequest {
        graph,
        targets: vec![TargetPort { node: id.clone(), port: None }],
        ..Default::default()
    };
    let node = req.graph.nodes.get_mut(&id).unwrap();
    let OpKind::Compute { call, shape, .. } = &mut node.kind else { panic!() };
    call.scope = InvocationScope::Global;
    call.output = tl_graph::OutputDelivery::Iterator;
    *shape = ComputeShape::ManyToMany;
    node.inputs.retain(|k, _| !k.contains(".by:"));
    node.inputs.insert("side:pos:1".into(), node.inputs["group:1"].clone());
    node.inputs.remove("group:1");
    let Arg::Input { delivery, .. } = call.args.get_mut("pos:0").unwrap() else { panic!() };
    *delivery = Delivery::Iterator;
    let Arg::Input { delivery, domain, .. } = call.args.get_mut("pos:1").unwrap() else { panic!() };
    *delivery = Delivery::Broadcast;
    *domain = "side:pos:1".into();
    let p = plan(req, &Base::default(), 0)?;
    assert!(matches!(p.stages.last().unwrap().volume, WorkVolume::Exact { chunks: 1, rows_upper_bound: 3 }));
    assert!(matches!(p.stages.last().unwrap().work, WorkKind::Bucketed));
    assert!(matches!(p.stages.iter().find(|s| s.node_id == side).unwrap().work, WorkKind::Source));
    Ok(())
}

#[test]
fn one_stage_routes_both_grouped_outputs() -> Result<()> {
    let (desired, node) = groups::cogroup(&["0", "1"]);
    let targets = ["0", "1"].map(|port| TargetPort { node: node.clone(), port: Some(port.into()) });
    let req = PlanRequest { graph: desired, targets: targets.into(), ..Default::default() };
    let p = plan(req, &Base::default(), 0)?;
    assert_eq!(p.stages.iter().filter(|s| s.node_id == node).count(), 1);
    assert!(matches!(p.stages.last().unwrap().work, WorkKind::Bucketed));
    let state = &p.resolved.nodes[&node];
    assert_eq!(state.tables.len(), 2);
    for table in state.tables.values() {
        assert_eq!(table.schema[0].name, "user");
        assert_eq!(table.schema[1].name, "value");
    }
    Ok(())
}

#[test]
fn historical_cogroup_proofs_match_only_unchanged_domain_order() -> Result<()> {
    use tl_catalog::Projection;
    for named in [false, true] {
        let (mut graph, mut id) = groups::cogroup(&[""]);
        if named {
            let mut op = graph.nodes.remove(&id).unwrap();
            let OpKind::Compute { call, .. } = &mut op.kind else { panic!() };
            let mut arg = call.args.remove("pos:1").unwrap();
            let tl_graph::Arg::Input { value, .. } = &mut arg else { panic!() };
            *value = tl_graph::Projection::Slot("kw:payments".into());
            call.args.insert("kw:payments".into(), arg);
            let input = op.inputs.remove("pos:1").unwrap();
            op.inputs.insert("kw:payments".into(), input);
            id = graph.insert(op)?;
        }
        let req = PlanRequest {
            graph,
            targets: vec![TargetPort { node: id.clone(), port: None }],
            ..Default::default()
        };
        let result = plan(req, &Base::default(), 0)?;
        let op = &result.graph.nodes[&id];
        let nodes = &result.resolved.nodes;
        let old_order = Projection::fingerprint(
            &id,
            false,
            Projection::slots(op),
            |slot, parent, port| Projection::sealed(&nodes[parent], slot, port),
            None,
        )?;
        assert_eq!(nodes[&id].snapshot_hash != old_order, named);
    }
    Ok(())
}
