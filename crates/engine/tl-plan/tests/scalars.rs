//! The scalars folded into a query follow their nodes to new identities and
//! never take part in a plan.
#[path = "support/sealed.rs"]
mod sealed;
mod support;
use support::Base;
use tl_core::{Hash, Map, Result};
use tl_graph::{
    Compilation, DesiredGraph, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode, PersistMode,
    PortRef, SourceMap, SqlScalar, SqlSpec, TypeSpec,
};
use tl_plan::{BaseSnapshot, PlanRequest, Pricing, derive_keys, finalize_plan, resolve_historical};

fn value(node: &NodeId) -> InputRef {
    InputRef { node: node.clone(), ..Default::default() }.at(0)
}

fn scalar(owner: Option<&NodeId>, node: &NodeId) -> SqlScalar {
    SqlScalar { owner: owner.cloned(), file: "main.tlane".into(), input: value(node) }
}

fn add(graph: &mut DesiredGraph, op: &str, kind: OpKind, inputs: Map<String, InputRef>) -> NodeId {
    let node = OpNode {
        id: NodeId::default(),
        kind,
        inputs,
        outputs: Map::from([(String::new(), vec![Field::new("value", TypeSpec::Int)])]),
        op_hash: op.into(),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
    };
    graph.insert(node).unwrap()
}

/// `kept = sql(rows)` with the scalar `low` folded into it. The names are the
/// operations of `kept` and `low`.
fn query(kept: &str, low: &str) -> (DesiredGraph, NodeId, NodeId) {
    let mut graph = DesiredGraph::default();
    let inline = |cell: &str| OpKind::Input(InputSpec::Inline(vec![vec![cell.into()]].into()));
    let rows = add(&mut graph, "rows", inline("7"), Map::new());
    let low = add(&mut graph, low, inline("5"), Map::new());
    let spec = SqlSpec {
        query: "SELECT value FROM \"$in0\" WHERE value >= 5".into(),
        incremental: true,
        volatile: false,
        mask: true,
        computed_filter: false,
        aligned: false,
        columns: vec![vec!["value".into()]],
        system_inputs: Default::default(),
        provenance: Map::new(),
    };
    let inputs = Map::from([("$in0".into(), InputRef { node: rows, ..Default::default() })]);
    let kept = add(&mut graph, kept, OpKind::Sql(spec), inputs);
    (graph, kept, low)
}

#[test]
fn rekeyed_history_keeps_the_scalars_of_a_query() -> Result<()> {
    let (graph, kept, low) = query("replacement", "new-low");
    let (_, old_kept, old_low) = query("original", "old-low");
    assert!(kept != old_kept && low != old_low);
    let mut base = Base::default();
    base.keep_map.insert("replacement".into(), "original".into());
    base.keep_map.insert("new-low".into(), "old-low".into());
    let gone = LineageId("left the graph".into());
    let mut names = SourceMap::default();
    names.sql_scalars.insert(
        kept.clone(),
        vec![
            scalar(None, &gone),
            scalar(Some(&gone), &low),
            scalar(None, &low),
            scalar(None, &low),
            // Which node owns a query only matters for its new identity here.
            scalar(Some(&kept), &low),
        ],
    );
    names.sql_scalars.insert(low, vec![scalar(None, &gone)]);
    names.sql_scalars.insert(gone, vec![scalar(None, &kept)]);
    resolve_historical(&(&base).into(), &graph, &mut names)?;
    assert_eq!(
        names.sql_scalars,
        Map::from([(old_kept.clone(), vec![scalar(None, &old_low), scalar(Some(&old_kept), &old_low)])])
    );
    Ok(())
}

#[test]
fn rekeyed_history_keeps_the_names_of_operations_in_fns() -> Result<()> {
    let (mut graph, kept, low) = query("replacement", "low");
    let (_, old_kept, _) = query("original", "low");
    let spec = graph.nodes[&kept].clone();
    let twin = add(&mut graph, "twin", spec.kind, spec.inputs);
    let mut base = Base::default();
    base.keep_map.insert("replacement".into(), "original".into());
    base.keep_map.insert("twin".into(), "original".into());
    let resolved = |twin_name: &str| -> Result<_> {
        let mut names = SourceMap::default();
        let gone = LineageId("left the graph".into());
        names.bindings = [(&kept, "picked"), (&twin, twin_name), (&low, "floor"), (&gone, "lost")]
            .map(|(id, name)| (id.clone(), name.to_owned()))
            .into();
        resolve_historical(&(&base).into(), &graph, &mut names)?;
        Ok(names.bindings)
    };
    let floor = (low.clone(), "floor".to_owned());
    assert_eq!(resolved("picked")?, Map::from([(old_kept, "picked".into()), floor.clone()]));
    // Converged operations with two names have none.
    assert_eq!(resolved("other")?, Map::from([floor]));
    Ok(())
}

#[test]
fn the_scalars_of_a_query_and_names_change_no_plan() -> Result<()> {
    let (graph, kept, low) = query("kept", "low");
    let plan = |sql_scalars, bindings| -> Result<Hash> {
        let mut names = SourceMap { sql_scalars, bindings, ..Default::default() };
        let row = InputRef { node: kept.clone(), ..Default::default() };
        names.tables.insert("main.tlane:kept".into(), PortRef { row, ..Default::default() });
        let compilation = Compilation { graph: graph.clone(), names };
        let request = PlanRequest::bind(compilation, &["main.tlane:kept".into()], "main".into(), None, None)?;
        let base = Base::default();
        let (keys, spec) = derive_keys(&request, &BaseSnapshot::from(&base))?;
        let probe = sealed::seal(&spec, &base.nodes, 0);
        Ok(finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?.plan_hash().clone())
    };
    let scalars = Map::from([(kept.clone(), vec![scalar(None, &low)])]);
    let bindings = Map::from([(kept.clone(), "picked".into())]);
    assert_eq!(plan(scalars, bindings)?, plan(Map::new(), Map::new())?);
    Ok(())
}
