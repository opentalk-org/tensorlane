#[path = "../../tl-graph/tests/support/numbers.rs"]
mod numbers;
#[path = "../../tl-catalog/tests/support/snapshot.rs"]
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
