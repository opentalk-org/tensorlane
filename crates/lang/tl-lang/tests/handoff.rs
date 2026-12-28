mod fixtures;
#[path = "../../../base/tl-graph/tests/support/numbers.rs"]
mod numbers;
#[path = "fixtures/numbers.rs"]
mod pipeline;

use tl_core::Result;
use tl_graph::{ComputeShape, DesiredGraph};
use tl_lang::Frontend;

#[test]
fn compiled_calls_preserve_their_domains_and_delivery() -> Result<()> {
    let compiled = Frontend::new(fixtures::no_sql).compile(&pipeline::sources())?;
    let encoded = serde_json::to_vec(&compiled.graph).unwrap();
    let graph: DesiredGraph = serde_json::from_slice(&encoded).unwrap();
    for (name, mut expected) in [
        ("data", numbers::input()),
        ("result", numbers::compute(ComputeShape::Map1To1)),
        ("expanded", numbers::compute(ComputeShape::Expand1ToN)),
        ("reduced", numbers::compute(ComputeShape::Reduce)),
    ] {
        expected.persist = tl_graph::PersistMode::Auto;
        let id = &compiled.names.tables[&format!("main.tlane:{name}")].row.node;
        assert_eq!(id, &expected.id);
        assert_eq!(serde_json::json!(graph.nodes[id]), serde_json::json!(expected));
    }
    Ok(())
}

#[test]
fn graph_round_trip_preserves_scopes_ports_and_feedback() -> Result<()> {
    use tl_graph::{InvocationScope, OpKind};

    let mut repo = pipeline::sources();
    repo.add(
        "more.py",
        "from typing import Iterator
def balance(a: list[int], b: Iterator[int]) -> tuple[int, int]: return sum(a), sum(b)
def tokens(xs: list[str]) -> list[list[str]]: return [x.split() for x in xs]
",
    );
    repo.add(
        "more.tlane",
        r#"from "more.py" import balance, tokens
        from "ops.py" import total
        external a: { user: str, amount: int }
        external b: { user: str, amount: int }
        let (left, right) = balance(a.amount, b.amount cogroup by a.user == b.user)
        let words = tokens(a.user, @batch<=8)
        let sums = total(a.amount group by a.user, @batch=2)
        let seed = [1]
        let series = loop(max_iters=3) {
            let history = [...seed, ...next_value]
            let next_value = total(history.value group all)
            return history
        }"#,
    );
    let compiled = Frontend::new(fixtures::no_sql).compile(&repo)?;
    let encoded = serde_json::to_vec(&compiled.graph).unwrap();
    let graph: DesiredGraph = serde_json::from_slice(&encoded).unwrap();
    let node = |name| &graph.nodes[&compiled.names.tables[&format!("more.tlane:{name}")].row.node];
    let call = |name| {
        let OpKind::Compute { call, .. } = &node(name).kind else { panic!() };
        call
    };
    assert!(std::ptr::eq(node("left"), node("right")));
    assert_eq!(node("left").outputs.len(), 2);
    assert_eq!(call("left").scope, InvocationScope::Keyed { keys: 1 });
    assert_eq!(call("left").participants().count(), 2);
    assert!(call("words").vectorized());
    assert_eq!(call("sums").scope, InvocationScope::Window { keys: 1, count: 2 });
    let OpKind::Loop { body, bindings, .. } = &node("series").kind else { panic!() };
    assert_eq!(bindings.feedback.len(), 1);
    assert!(body.nodes.contains_key(&bindings.states().next().unwrap().node));
    Ok(())
}
