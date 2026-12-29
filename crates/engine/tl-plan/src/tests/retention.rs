//! Which `auto` results may stay out of storage. Every price below makes each
//! candidate cheaper to recompute than to keep.
use super::audio::{clips, map, plan as unpriced, source};
use super::support::Base;
use crate::{CostHistory, OperationPolicy, Plan, PlanRequest, Pricing, ProbeResult};
use tl_core::{Map, Result};
use tl_graph::{
    Arg, CallSpec, ComputeShape, Delivery, DesiredGraph, InputOrder, InputRef, InvocationScope, LoopBindings,
    LoopExport, NodeId, OpKind, OpNode, PersistMode, Projection, Runtime, TargetPort,
};
use tl_run::{CostPricing, CostSample};
use tl_types::{ValueMode, ValuePolicy};

fn cheap() -> Pricing {
    let sample = CostSample { rows: 1, bytes: 2 << 20, worker_s: 0.25, ..Default::default() };
    let price = CostPricing {
        worker_usd_per_s: 1.0,
        storage_usd_per_gb_day: 1e9 / f64::from(2 << 20),
        ..Default::default()
    };
    let history = CostHistory { sample, ..Default::default() };
    Pricing {
        store_pricing: Some(price),
        history: Map::from([("transcribe".into(), history.clone()), ("filter".into(), history)]),
        ..Default::default()
    }
}

fn plan(req: &PlanRequest, mut facts: ProbeResult, pricing: &Pricing) -> Result<Plan> {
    let base = Base::default();
    let (keys, spec) = crate::derive_keys(req, &(&base).into())?;
    facts.binding = spec.binding;
    crate::finalize_plan(keys, &facts, &Map::new(), pricing)
}

fn auto(graph: &mut DesiredGraph, id: &NodeId) {
    graph.nodes.get_mut(id).unwrap().persist = PersistMode::Auto;
}

/// `clips -> transcribe (auto) -> embed`.
fn chain() -> (PlanRequest, NodeId, NodeId) {
    let (mut req, input, first) = clips();
    map(&mut req, &first, "embed");
    auto(&mut req.graph, &first);
    (req, input, first)
}

#[test]
fn a_dropped_result_stores_no_single_answers() -> Result<()> {
    let (req, input, first) = chain();
    let facts = source(&input, "a", "pcm", "label");
    let mut pricing = cheap();
    let kept = plan(&req, facts.clone(), &Pricing::default())?;
    assert!(kept.stages[0].value_policy.is_some());
    // Also when the store asks for them.
    let reuse = Some(ValuePolicy { probe: ValueMode::Auto, fill: ValueMode::Force });
    let policy = OperationPolicy { runtime: Runtime::Python, retention: None, reuse };
    pricing.policies.insert("transcribe".into(), policy);
    let p = plan(&req, facts, &pricing)?;
    assert_eq!(p.graph.nodes[&first].persist, PersistMode::Ephemeral);
    assert_eq!(p.stages[0].node_id, first);
    assert_eq!(p.stages[0].value_policy, None);
    assert!(p.stages[0].answers.is_empty());
    Ok(())
}

#[test]
fn a_temporary_result_cannot_be_told_to_store_its_answers() -> Result<()> {
    let (mut req, input, first) = chain();
    req.graph.nodes.get_mut(&first).unwrap().persist = PersistMode::Ephemeral;
    let facts = source(&input, "a", "pcm", "label");
    assert_eq!(unpriced(&req, &Base::default(), facts.clone())?.stages[0].value_policy, None);
    let reuse = Some(ValuePolicy { probe: ValueMode::Off, fill: ValueMode::Force });
    let policy = OperationPolicy { runtime: Runtime::Python, retention: None, reuse };
    let pricing = Pricing { policies: Map::from([("transcribe".into(), policy)]), ..Default::default() };
    let refused = plan(&req, facts, &pricing).unwrap_err().to_string();
    assert!(refused.contains("forced value reuse requires a stored"), "{refused}");
    Ok(())
}

#[test]
fn a_reader_that_gathers_ancestor_cells_keeps_its_producer() -> Result<()> {
    // `combine(row.value, other.label)`: `row` is the map, `other` has rows of its own.
    let (mut req, input, first) = clips();
    let combined = map(&mut req, &first, "combine");
    let picked = req.graph.insert(OpNode {
        op_hash: "picked".into(),
        kind: OpKind::Compute {
            shape: ComputeShape::ManyToMany,
            runtime: Runtime::Python,
            call: Box::default(),
        },
        inputs: Map::from([("group:0".into(), InputRef { node: input.clone(), ..Default::default() })]),
        ..req.graph.nodes[&input].clone()
    })?;
    for gathers in [false, true] {
        let mut req = req.clone();
        let mut node = req.graph.nodes.remove(&combined).unwrap();
        let cell = if gathers { &picked } else { &input };
        node.inputs.insert("pos:1".into(), InputRef { node: cell.clone(), ..Default::default() }.at(1));
        let OpKind::Compute { call, .. } = &mut node.kind else { panic!() };
        let value = Projection::Slot("pos:1".into());
        call.args.insert("pos:1".into(), Arg::Input { domain: "row".into(), value, delivery: Delivery::Row });
        let id = req.graph.insert(node)?;
        req.targets = vec![TargetPort { node: id.clone(), port: None }];
        auto(&mut req.graph, &first);
        assert_eq!(req.graph.gathers_ancestor(&req.graph.nodes[&id]), gathers);
        let p = plan(&req, source(&input, "a", "pcm", "label"), &cheap())?;
        assert_eq!(p.report.auto_drops.contains_key(&first), !gathers);
        // What is not stored has to be read live.
        let reader = p.stages.iter().position(|s| s.node_id == id).unwrap();
        assert_eq!(p.stream_stage(reader).is_some(), !gathers);
    }
    Ok(())
}

/// Windows in completion order wait until a concurrent producer has sealed that order.
#[test]
fn a_reader_that_waits_for_the_sealed_order_keeps_its_producer() -> Result<()> {
    for order in [InputOrder::Input, InputOrder::Ready] {
        let (mut req, input, first) = clips();
        let producer = req.graph.nodes.get_mut(&first).unwrap();
        producer.hints.insert("concurrency".into(), "8".into());
        producer.persist = PersistMode::Auto;
        let row = InputRef { node: first.clone(), ..Default::default() };
        let value = Projection::Slot("pos:0".into());
        let rows = Arg::Input { domain: "group:0".into(), value, delivery: Delivery::Iterator };
        let call = CallSpec {
            scope: InvocationScope::Keyed { keys: 1 },
            order,
            args: Map::from([("pos:0".into(), rows)]),
            key: vec!["key:0".into()],
            ..Default::default()
        };
        let mut reader = super::audio::op(
            "by-key",
            OpKind::Compute { shape: ComputeShape::Reduce, runtime: Runtime::Python, call: Box::new(call) },
        );
        reader.inputs = Map::from([
            ("group:0".into(), row.clone()),
            ("pos:0".into(), row.at(0)),
            ("key:0".into(), row.at(0)),
        ]);
        let id = req.graph.insert(reader)?;
        req.targets = vec![TargetPort { node: id.clone(), port: None }];
        let mut facts = source(&input, "a", "pcm", "label");
        if order == InputOrder::Ready {
            facts.observations.entry(id).or_default().order = Some("trace".into());
        }
        let p = plan(&req, facts, &cheap())?;
        assert!(p.report.pending.is_empty());
        assert_eq!(p.report.auto_drops.contains_key(&first), order == InputOrder::Input);
    }
    Ok(())
}

#[test]
fn a_loop_keeps_every_result_that_it_exports() -> Result<()> {
    for exported in [false, true] {
        // The body is `clips -> transcribe (auto) -> embed`.
        let (chain, input, first) = chain();
        let last = chain.targets[0].node.clone();
        let mut body = chain.graph;
        let mut outer = PlanRequest::default();
        outer.graph.insert(body.nodes.remove(&input).unwrap())?;
        let export = |id: &NodeId| {
            let row = InputRef { node: id.clone(), ..Default::default() };
            LoopExport { columns: vec![row.at(0)], row }
        };
        let mut exports = Map::from([("0".into(), export(&last))]);
        if exported {
            exports.insert("1".into(), export(&first));
        }
        let schema = body.nodes[&last].outputs[""].clone();
        let outputs = exports.keys().map(|port: &String| (port.clone(), schema.clone())).collect();
        let bindings = LoopBindings { exports, ..Default::default() };
        let node = OpNode {
            id: NodeId::default(),
            inputs: bindings.captures(&body),
            op_hash: bindings.hash(Some(2), None),
            kind: OpKind::Loop { body: Box::new(body), bindings, stop_cond: None, max_iters: Some(2) },
            outputs,
            persist: PersistMode::Stored,
            actors: vec![],
            hints: Map::new(),
        };
        let looped = outer.graph.insert(node)?;
        // Only the first port is asked for: the loop still holds the other one.
        outer.targets = vec![TargetPort { node: looped.clone(), port: Some("0".into()) }];
        let p = plan(&outer, source(&input, "a", "pcm", "label"), &cheap())?;
        let id = &p.loop_run(&looped).unwrap().iterations()[0].ids[&first];
        assert_eq!(p.report.auto_drops.contains_key(id), !exported);
        let persist = p.graph.nodes[id].persist;
        assert_eq!(persist == PersistMode::Ephemeral, !exported, "{persist:?}");
    }
    Ok(())
}
