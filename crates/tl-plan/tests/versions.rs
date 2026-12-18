mod support;
use support::Base;
use tl_catalog::{BaseSnapshot, Pricing, ProbeResult, TableRoot};
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{
    ComputeShape, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime,
    SqlSpec, TargetPort, TypeSpec, lineage,
};
use tl_plan::{PlanRequest, derive_keys, finalize_plan};
#[path = "support/pinned.rs"]
mod pinned;
use pinned::pinned;

fn node(kind: OpKind, op_hash: Hash) -> OpNode {
    OpNode {
        id: NodeId::default(),
        kind,
        inputs: Map::new(),
        actors: vec![],
        outputs: Map::from([("".into(), vec![Field::new("value", TypeSpec::Int)])]),
        op_hash,
        persist: PersistMode::Stored,
        hints: Map::new(),
    }
}
fn version(req: &mut PlanRequest, source: TargetPort) -> NodeId {
    let hash = source.version_hash("v1");
    let kind = OpKind::Input(InputSpec::Version { source, reference: "v1".into() });
    let id = req.graph.insert(node(kind, hash)).unwrap();
    req.targets.push(TargetPort { node: id.clone(), port: None });
    id
}
fn historical(port: &str, writer: &str) -> (tl_graph::Schema, TableRoot) {
    (
        vec![Field::new("value", TypeSpec::Int)],
        TableRoot {
            content: tl_core::digest("projection", [port, writer]),
            domain: "selection".into(),
            columns: vec![port.into()],
            rows: 1,
            blocks: 1,
        },
    )
}

#[test]
fn selected_ports_are_probed_and_projected_independently() -> Result<()> {
    let mut req = PlanRequest::default();
    let mut probe = ProbeResult::default();
    let prior = pinned("commit", ["0", "1"].map(|p| (p.to_string(), historical(p, "writer"))).into());
    let mut wanted = Map::new();
    for p in ["0", "1"] {
        let src = TargetPort { node: LineageId("loop".into()), port: Some(p.into()) };
        let id = version(&mut req, src.clone());
        probe.versions.insert(id.clone(), prior.clone());
        wanted.insert(id, (src, "v1".to_string()));
    }
    let base = Base::default();
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    assert_eq!(spec.versions.len(), 2);
    assert_eq!(spec.versions, wanted);
    probe.binding = spec.binding;
    let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
    assert!(plan.stages.is_empty());
    for (id, (src, _)) in wanted {
        let port = src.port.unwrap();
        let state = &plan.resolved.nodes[&id];
        assert_eq!(state.tables.len(), 1);
        assert_eq!(state.tables[""].root.as_ref(), Some(&prior.proof.ports[&port]));
        assert_eq!(state.execution.as_ref(), Some(&prior.proof.execution));
    }
    for version in probe.versions.values_mut() {
        version.proof.available.remove("1");
    }
    let run = |request| {
        let (keys, spec) = derive_keys(&request, &BaseSnapshot::from(&base))?;
        let probe = ProbeResult { binding: spec.binding, ..probe.clone() };
        finalize_plan(keys, &probe, &Map::new(), &Pricing::default())
    };
    assert!(matches!(run(req.clone()), Err(Error::VersionGone(_))));
    req.targets.pop();
    assert!(run(req.clone())?.stages.is_empty());
    let id = &req.targets[0].node;
    probe.versions.get_mut(id).unwrap().proof.ports.get_mut("1").unwrap().domain.clear();
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    probe.binding = spec.binding;
    assert!(matches!(
        finalize_plan(keys, &probe, &Map::new(), &Pricing::default()),
        Err(Error::VersionGone(_))
    ));
    Ok(())
}

#[test]
fn changed_writer_invalidates_sql_even_with_identical_bytes() -> Result<()> {
    let mut req = PlanRequest::default();
    let src = version(&mut req, TargetPort { node: LineageId("union".into()), port: None });
    let mut sql = node(
        OpKind::Sql(SqlSpec {
            system_inputs: ["t".to_string()].into(),
            query: "SELECT _source FROM t".into(),
            columns: vec![vec![]],
            incremental: true,
            mask: false,
        }),
        "sql".into(),
    );
    sql.inputs.insert("t".into(), InputRef { node: src.clone(), ..Default::default() });
    let view = req.graph.insert(sql)?;
    req.targets = vec![TargetPort { node: view.clone(), port: None }];
    let mut base = Base::default();
    for (commit, writer, stages) in [("c1", "a", 1), ("c2", "a", 0), ("c3", "b", 1), ("c4", "b", 0)] {
        let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
        let mut probe = catalog::sealed(&spec, &base.nodes, 0);
        let prior = pinned(commit, Map::from([("".into(), historical("same", writer))]));
        probe.versions.insert(src.clone(), prior);
        let p = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
        assert_eq!(p.stages.len(), stages);
        assert!(p.stages.iter().all(|s| s.node_id == view));
        base.nodes = p.resolved.nodes;
    }
    Ok(())
}

#[test]
fn keep_projects_the_same_historical_port_after_rekeying() -> Result<()> {
    let mut req = PlanRequest::default();
    let mut producer = node(
        OpKind::Compute { shape: ComputeShape::ManyToMany, runtime: Runtime::Python, call: Box::default() },
        "current".into(),
    );
    let schema = producer.outputs.remove("").unwrap();
    producer.outputs = Map::from([("left".into(), schema.clone()), ("right".into(), schema)]);
    let id = req.graph.insert(producer)?;
    let source = TargetPort { node: id, port: Some("right".into()) };
    version(&mut req, source);
    let mut base = Base::default();
    base.keep_map.insert("current".into(), "prior".into());
    let (_, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    let port = TargetPort { node: lineage("prior", &Map::new()), port: Some("right".into()) };
    let historical = lineage(&port.version_hash("v1"), &Map::new());
    assert_eq!(spec.versions, Map::from([(historical, (port, "v1".into()))]));
    Ok(())
}

#[path = "../../tl-catalog/tests/support/mod.rs"]
mod catalog;
