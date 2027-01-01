//! What a call over a spread was written as follows its nodes to their new
//! identities and never takes part in a plan.
#[path = "support/sealed.rs"]
mod sealed;
mod support;
use support::Base;
use tl_core::{Hash, Map, Result};
use tl_graph::{
    CallSpec, Compilation, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LineageId, NodeId, OpKind,
    OpNode, PersistMode, PortRef, Runtime, SourceMap, SpreadSource, TypeSpec,
};
use tl_plan::{BaseSnapshot, PlanRequest, Pricing, derive_keys, finalize_plan, resolve_historical};

fn read(node: &NodeId) -> InputRef {
    InputRef { node: node.clone(), ..Default::default() }
}

fn add(graph: &mut DesiredGraph, op: &str, kind: OpKind, inputs: &[(&str, &NodeId)]) -> NodeId {
    let node = OpNode {
        id: NodeId::default(),
        kind,
        inputs: inputs.iter().map(|(slot, node)| ((*slot).to_owned(), read(node))).collect(),
        outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
        op_hash: op.into(),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    graph.insert(node).unwrap()
}

fn call(shape: ComputeShape) -> OpKind {
    OpKind::Compute { shape, runtime: Runtime::Python, call: Box::new(CallSpec::default()) }
}

/// `takes = describe(clips.x)` over `clips = [...a, ...b]`, where the call on
/// `b` reads a view. `source` is the operation that makes `a`.
struct Takes {
    graph: DesiredGraph,
    clips: NodeId,
    view: NodeId,
    calls: Vec<NodeId>,
    takes: NodeId,
}

impl Takes {
    fn new(source: &str) -> Self {
        let mut graph = DesiredGraph::default();
        let g = &mut graph;
        let a = add(g, source, call(ComputeShape::Source), &[]);
        let b = add(g, "b", OpKind::Input(InputSpec::Inline(vec![vec!["7".into()]].into())), &[]);
        let clips = add(g, "union", OpKind::Union, &[("0", &a), ("1", &b)]);
        let view = add(g, "view", call(ComputeShape::Map1To1), &[("row", &b)]);
        let calls = [(&a, &a), (&b, &view)]
            .map(|(row, x)| add(g, "describe", call(ComputeShape::Map1To1), &[("row", row), ("pos:0", x)]));
        let takes = add(g, "union", OpKind::Union, &[("0", &calls[0]), ("1", &calls[1])]);
        Self { graph, clips, view, calls: calls.into(), takes }
    }

    fn source(&self) -> SpreadSource {
        let inputs = ["pos:0", "row"].map(|slot| (slot.to_owned(), read(&self.clips)));
        SpreadSource { owner: None, inputs: inputs.into(), views: vec![self.view.clone()] }
    }

    fn names(&self) -> SourceMap {
        let mut names = SourceMap::default();
        names
            .tables
            .insert("main.tlane:takes".into(), PortRef { row: read(&self.takes), ..Default::default() });
        names.spreads.insert(self.takes.clone(), self.calls.clone());
        names.spread_sources.insert(self.takes.clone(), vec![self.source()]);
        names
    }
}

#[test]
fn rekeyed_history_keeps_what_a_spread_was_written_as() -> Result<()> {
    let (current, archived) = (Takes::new("replacement"), Takes::new("original"));
    assert!(current.takes != archived.takes && current.clips != archived.clips);
    // A view of an unchanged writer keeps its identity.
    assert_eq!(current.view, archived.view);
    let mut base = Base::default();
    base.keep_map.insert("replacement".into(), "original".into());
    base.keep_map.insert("view".into(), "archived-view".into());
    let mut names = current.names();
    // Which node owns a call only matters for its new identity here.
    let looped = SpreadSource { owner: Some(current.clips.clone()), ..current.source() };
    names.spread_sources.get_mut(&current.takes).unwrap().push(looped);
    resolve_historical(&(&base).into(), &current.graph, &mut names)?;
    let view = tl_graph::lineage("archived-view", &current.graph.nodes[&current.view].inputs);
    let takes = &names.tables["main.tlane:takes"].row.node;
    assert_ne!(*takes, current.takes);
    let written = SpreadSource { views: vec![view], ..archived.source() };
    let looped = SpreadSource { owner: Some(archived.clips.clone()), ..written.clone() };
    assert_eq!(names.spread_sources, Map::from([(takes.clone(), vec![written, looped])]));
    assert!(names.spreads.keys().eq(names.spread_sources.keys()));
    Ok(())
}

#[test]
fn a_spread_whose_source_left_the_graph_is_dropped_without_failing() -> Result<()> {
    let spread = Takes::new("a");
    let gone = LineageId("left the graph".into());
    let drops: [fn(&mut SpreadSource, NodeId); 3] = [
        |source, gone| source.owner = Some(gone),
        |source, gone| source.views.push(gone),
        |source, gone| source.inputs.get_mut("row").unwrap().node = gone,
    ];
    for drop in drops {
        let mut names = spread.names();
        let sources = names.spread_sources.get_mut(&spread.takes).unwrap();
        drop(&mut sources[0], gone.clone());
        resolve_historical(&(&Base::default()).into(), &spread.graph, &mut names)?;
        assert!(names.spread_sources.is_empty());
        // Another call with the same results stays.
        let mut names = spread.names();
        let sources = names.spread_sources.get_mut(&spread.takes).unwrap();
        sources.insert(0, spread.source());
        drop(&mut sources[0], gone.clone());
        resolve_historical(&(&Base::default()).into(), &spread.graph, &mut names)?;
        assert_eq!(names.spread_sources[&spread.takes], [spread.source()]);
        // Cache rules still reach the calls.
        assert_eq!(names.spreads, Map::from([(spread.takes.clone(), spread.calls.clone())]));
    }
    Ok(())
}

#[test]
fn what_a_spread_was_written_as_changes_no_plan() -> Result<()> {
    let spread = Takes::new("a");
    let plan = |names: SourceMap| -> Result<Hash> {
        let compilation = Compilation { graph: spread.graph.clone(), names };
        let refresh = Some("REFRESH main.tlane:takes");
        let request =
            PlanRequest::bind(compilation, &["main.tlane:takes".into()], "main".into(), refresh, None)?;
        let base = Base::default();
        let (keys, spec) = derive_keys(&request, &BaseSnapshot::from(&base))?;
        let probe = sealed::seal(&spec, &base.nodes, 0);
        Ok(finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?.plan_hash().clone())
    };
    let plain = SourceMap { spread_sources: Map::new(), ..spread.names() };
    assert_eq!(plan(spread.names())?, plan(plain)?);
    Ok(())
}
