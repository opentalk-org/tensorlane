mod support;
use serde_json::{Value, from_str, from_value};
use support::Base;
use tl_core::Result;
use tl_graph::{DesiredGraph, InputRef, PortRef, SourceMap};
use tl_plan::resolve_historical;

#[test]
fn historical_alias_uses_the_archived_keep_map() -> Result<()> {
    let fixture: Value = from_str(include_str!("../../../contracts/planning/cached.json")).unwrap();
    let mut base: Base = from_value(fixture["base"].clone()).unwrap();
    let mut graph: DesiredGraph = from_str(include_str!("../../../contracts/graph/simple.json")).unwrap();
    let target: tl_graph::NodeId = from_value(fixture["base"]["targets"][0]["node"].clone()).unwrap();
    let mut node = graph.nodes.remove(&target).unwrap();
    base.keep_map.insert("replacement".into(), node.op_hash);
    node.op_hash = "replacement".into();
    let current = graph.insert(node)?;
    assert_ne!(current, target);
    let mut names = SourceMap::default();
    let row = InputRef { node: current, ..Default::default() };
    names.tables.insert("main.tlane:renamed".into(), PortRef { row, ..Default::default() });
    let graph = resolve_historical(&(&base).into(), &graph, &mut names)?;
    let rebound = &names.tables["main.tlane:renamed"].row.node;
    assert_eq!(rebound, &target);
    assert_eq!(graph.nodes[rebound].tables[""].chunks[0].rows, 2);
    Ok(())
}
