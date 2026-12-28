use super::*;

fn row(id: &NodeId) -> InputRef {
    InputRef { node: id.clone(), port: None, column: None }
}

fn node(code: &str, kind: OpKind, inputs: &[(&str, InputRef)]) -> OpNode {
    let inputs: Map<_, _> = inputs.iter().map(|(s, r)| (s.to_string(), r.clone())).collect();
    OpNode {
        id: lineage(code, &inputs),
        kind,
        inputs,
        actors: vec![],
        outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
        op_hash: code.into(),
        persist: PersistMode::Stored,
        hints: TuneHints::new(),
    }
}

fn compute() -> OpKind {
    OpKind::Compute { shape: ComputeShape::Map1To1, runtime: Runtime::Python, call: Box::default() }
}

struct Ramp {
    start: NodeId,
    state: NodeId,
    current: NodeId,
    next: NodeId,
    constant: NodeId,
    op: OpNode,
}

/// lang.md `ramp`: `state = [...start, ...next_val]` feeds `largest`, then `double`.
fn ramp(stop: Option<&str>, max: Option<u32>) -> Ramp {
    let start = node("start", OpKind::Input(InputSpec::Inline(Default::default())), &[]);
    let feedback = node(
        "feedback-0",
        OpKind::Input(InputSpec::Feedback(0)),
        &[("seed", row(&start.id)), ("seed.0", row(&start.id).at(0))],
    );
    let current =
        node("largest", compute(), &[("row", row(&feedback.id)), ("pos:0", row(&feedback.id).at(0))]);
    let next = node("double", compute(), &[("row", row(&current.id)), ("pos:0", row(&current.id).at(0))]);
    let state = node("union", OpKind::Union, &[("$in0", row(&start.id)), ("$in1", row(&next.id))]);
    let constant = node("constant", compute(), &[("row", row(&start.id))]);
    let mut body = DesiredGraph::default();
    for n in [&feedback, &current, &next, &state, &constant] {
        body.nodes.insert(n.id.clone(), n.clone());
    }
    let export = |id: &NodeId| LoopExport { row: row(id), columns: vec![row(id).at(0)] };
    let bindings = LoopBindings {
        exports: Map::from([
            ("0".into(), export(&state.id)),
            ("1".into(), export(&current.id)),
            ("2".into(), export(&next.id)),
            ("3".into(), export(&constant.id)),
        ]),
        stop_inputs: Map::from([("$1.0".into(), row(&current.id).at(0))]),
        feedback: vec!["0".into()],
    };
    let mut op = node(&bindings.hash(max, stop), compute(), &[]);
    op.inputs = bindings.captures(&body);
    op.id = lineage(&op.op_hash, &op.inputs);
    op.kind =
        OpKind::Loop { body: Box::new(body), stop_cond: stop.map(str::to_owned), max_iters: max, bindings };
    Ramp { start: start.id, state: state.id, current: current.id, next: next.id, constant: constant.id, op }
}

#[test]
fn first_iteration_reads_the_seed_and_keeps_feedback_free_identities() {
    let r = ramp(Some("($1.0 >= 20)"), Some(6));
    let first = iteration(&r.op, None).unwrap();
    assert_eq!(first.number, 1);
    // Every instance is content addressed, so a worker can verify it.
    for node in first.nodes.values().chain(&first.until) {
        assert_eq!(node.id, lineage(&node.op_hash, &node.inputs));
    }
    // An operation that reads no feedback keeps its compiled identity.
    assert_eq!(first.ids[&r.constant], r.constant);
    assert_eq!(first.nodes.len(), 4, "the placeholder has no operation");
    let current = &first.nodes[&first.ids[&r.current]];
    assert_eq!(current.inputs["row"], row(&r.start));
    assert_eq!(current.inputs["pos:0"], row(&r.start).at(0));
    let until = first.until.as_ref().unwrap();
    assert_eq!(until.loop_stage(), Some(LoopStage::Until));
    assert_eq!(until.inputs["$1.0"], row(&first.ids[&r.current]).at(0));
}

#[test]
fn later_iterations_read_the_previous_sealed_binding() {
    let r = ramp(Some("($1.0 >= 20)"), Some(6));
    let first = iteration(&r.op, None).unwrap();
    let second = iteration(&r.op, Some(&first)).unwrap();
    assert_eq!(second.number, 2);
    let current = &second.nodes[&second.ids[&r.current]];
    let state = &first.ids[&r.state];
    assert_eq!(current.inputs["row"], row(state), "iteration 2 reads iteration 1's state");
    assert_eq!(current.inputs["pos:0"], row(state).at(0));
    for id in [&r.state, &r.current, &r.next] {
        assert_ne!(second.ids[id], first.ids[id]);
    }
    let next = &second.nodes[&second.ids[&r.next]];
    assert_eq!(next.inputs["row"], row(&second.ids[&r.current]));
    assert_eq!(second.exports["0"].row, row(&second.ids[&r.state]));
    // A loop-invariant operation runs once, in iteration 1.
    assert_eq!(second.ids[&r.constant], r.constant);
    assert!(!second.nodes.contains_key(&r.constant));
    let third = iteration(&r.op, Some(&second)).unwrap();
    assert!(third.ids.values().all(|id| !second.nodes.contains_key(id) || id == &r.constant));
    assert_ne!(third.until.as_ref().unwrap().id, second.until.as_ref().unwrap().id);
}

#[test]
fn stop_criteria_never_change_instance_identities() {
    let a = ramp(Some("($1.0 >= 20)"), Some(6));
    let b = ramp(Some("($1.0 >= 40)"), Some(9));
    assert_ne!(a.op.id, b.op.id);
    let (a1, b1) = (iteration(&a.op, None).unwrap(), iteration(&b.op, None).unwrap());
    let (a2, b2) = (iteration(&a.op, Some(&a1)).unwrap(), iteration(&b.op, Some(&b1)).unwrap());
    assert_eq!(a2.ids, b2.ids);
    assert_ne!(a2.until.unwrap().id, b2.until.unwrap().id, "the decision belongs to its condition");
    assert!(iteration(&ramp(None, Some(3)).op, None).unwrap().until.is_none());
}

#[test]
fn actor_calls_continue_from_the_previous_iteration() {
    let mut r = ramp(None, Some(3));
    let OpKind::Loop { body, .. } = &mut r.op.kind else { unreachable!() };
    let actor: ActorId = "acc".into();
    let mut first = node("first", compute(), &[("row", row(&r.current))]);
    first.actors = vec![actor.clone()];
    first.id = lineage(&first.op_hash, &first.inputs);
    let mut second = node("second", compute(), &[("row", row(&r.next)), (ACTOR_STATE, row(&first.id))]);
    second.actors = vec![actor.clone()];
    body.nodes.insert(first.id.clone(), first.clone());
    body.nodes.insert(second.id.clone(), second.clone());
    body.actors.insert(
        actor.clone(),
        ActorSpec { call: Default::default(), deterministic: true, hints: Map::new() },
    );
    let one = iteration(&r.op, None).unwrap();
    assert!(!one.nodes[&one.ids[&first.id]].inputs.contains_key(ACTOR_STATE));
    let two = iteration(&r.op, Some(&one)).unwrap();
    let continued = &two.nodes[&two.ids[&first.id]];
    let previous = row(&one.ids[&second.id]);
    assert_eq!(continued.inputs[ACTOR_STATE], previous, "iteration 2 continues from iteration 1");
    // The loop forwards each actor's last call site of its last iteration.
    let OpKind::Loop { body, .. } = &r.op.kind else { unreachable!() };
    assert_eq!(last_calls(body)[&actor], second.id);
}
