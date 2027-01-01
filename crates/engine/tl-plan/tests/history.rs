#[path = "../../../base/tl-graph/tests/support/numbers.rs"]
mod numbers;
#[path = "support/snapshot.rs"]
mod snapshot;
mod support;
use support::Base;
use tl_core::Result;
use tl_graph::{InputRef, PortRef, SourceMap};
use tl_plan::resolve_historical;

#[test]
fn historical_alias_uses_the_archived_keep_map() -> Result<()> {
    let mut base = Base { nodes: snapshot::nodes(false), ..Default::default() };
    let mut graph = snapshot::graph();
    let target: tl_graph::NodeId = tl_graph::LineageId(snapshot::OUTPUT.into());
    let mut node = graph.nodes.remove(&target).unwrap();
    base.keep_map.insert("replacement".into(), node.op_hash);
    node.op_hash = "replacement".into();
    let current = graph.insert(node)?;
    assert_ne!(current, target);
    let mut names = SourceMap::default();
    let row = InputRef { node: current, ..Default::default() };
    names.tables.insert("main.tlane:renamed".into(), PortRef { row, ..Default::default() });
    let nodes = resolve_historical(&(&base).into(), &graph, &mut names)?;
    let rebound = &names.tables["main.tlane:renamed"].row.node;
    assert_eq!(rebound, &target);
    assert!(std::ptr::eq(nodes, &base.nodes));
    assert_eq!(nodes[rebound].tables[""].root.as_ref().unwrap().rows, 2);
    Ok(())
}

// Regression: an archived graph's KEEP rekey must carry each node's fn
// expansion chain and statement to the node's new id, or the Workbench loses
// them in History.
#[test]
fn rekeyed_history_keeps_fn_expansion_chains_and_statements() -> Result<()> {
    use tl_graph::{ExpansionFrame, SourceSpan};
    let mut base = Base { nodes: snapshot::nodes(false), ..Default::default() };
    let mut graph = snapshot::graph();
    let target: tl_graph::NodeId = tl_graph::LineageId(snapshot::OUTPUT.into());
    let mut node = graph.nodes.remove(&target).unwrap();
    base.keep_map.insert("replacement".into(), node.op_hash);
    node.op_hash = "replacement".into();
    let current = graph.insert(node)?;
    let span = |start| SourceSpan { file: "main.tlane".into(), start, end: start + 1 };
    let frames = vec![ExpansionFrame { function: "stage".into(), call: span(40), body: span(10) }];
    let mut names = SourceMap::default();
    names.expansions.insert(current.clone(), frames.clone());
    names.spans.insert(current.clone(), span(40));
    names.spans.insert(tl_graph::LineageId("left the graph".into()), span(70));
    resolve_historical(&(&base).into(), &graph, &mut names)?;
    assert_eq!(names.expansions, [(target.clone(), frames)].into_iter().collect());
    assert_eq!(names.spans, [(target, span(40))].into_iter().collect());
    Ok(())
}
