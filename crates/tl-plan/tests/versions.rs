mod support;
use support::Base;
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{
    ComputeShape, Field, InputRef, InputSpec, LineageId, NodeId, OpKind, OpNode, PersistMode, Runtime,
    SqlSpec, TargetPort, TypeSpec, lineage,
};
use tl_plan::{
    BaseSnapshot, PlanRequest, Pricing, ProbeResult, ResolvedNode, ResolvedTable, derive_keys, finalize_plan,
};
use tl_run::ArtifactId;
use tl_work::{ChunkVersion, UnitKey};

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
fn historical(port: &str, writer: &str) -> ResolvedTable {
    ResolvedTable {
        chunks: vec![ChunkVersion {
            writer: Some(LineageId(writer.into())),
            hash: port.into(),
            rows: 1,
            artifact: Some(ArtifactId(port.into())),
            ..Default::default()
        }],
        schema: vec![Field::new("value", TypeSpec::Int)],
        ..Default::default()
    }
}

#[test]
fn selected_ports_are_probed_and_projected_independently() -> Result<()> {
    let mut req = PlanRequest::default();
    let mut probe = ProbeResult::default();
    let mut prior = ResolvedNode::default();
    for port in ["0", "1"] {
        prior.tables.insert(port.into(), historical(port, "writer"));
        prior.ready.insert((Some(port.into()), UnitKey::Global), ArtifactId(port.into()));
    }
    let mut wanted = Map::new();
    for p in ["0", "1"] {
        let src = TargetPort { node: LineageId("loop".into()), port: Some(p.into()) };
        let id = version(&mut req, src.clone());
        probe.versions.insert(id.clone(), ("commit".into(), prior.clone()));
        wanted.insert(id, (src, "v1".to_string()));
    }
    let base = Base::default();
    let (keys, spec) = derive_keys(&req, &BaseSnapshot::from(&base))?;
    assert_eq!(spec.versions.len(), 2);
    assert_eq!(spec.versions, wanted);
    let plan = finalize_plan(keys, &probe, &Map::new(), &Pricing::default())?;
    assert!(plan.stages.is_empty());
    for (id, (src, _)) in wanted {
        let port = src.port.unwrap();
        let state = &plan.resolved.nodes[&id];
        assert_eq!(state.tables.len(), 1);
        assert_eq!(state.tables[""].chunks[0].hash, port);
        assert_eq!(state.ready, Map::from([((None, UnitKey::Global), ArtifactId(port))]));
    }
    probe.evicted.insert(ArtifactId("1".into()));
    let run = |request| {
        finalize_plan(
            derive_keys(&request, &BaseSnapshot::from(&base))?.0,
            &probe,
            &Map::new(),
            &Pricing::default(),
        )
    };
    assert!(matches!(run(req.clone()), Err(Error::VersionGone(_))));
    req.targets.pop();
    assert!(run(req)?.stages.is_empty());
    Ok(())
}

#[test]
fn changed_writer_invalidates_sql_even_with_identical_bytes() -> Result<()> {
    let mut req = PlanRequest::default();
    let src = version(&mut req, TargetPort { node: LineageId("union".into()), port: None });
    let mut sql = node(
        OpKind::Sql(SqlSpec {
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
        let mut probe = ProbeResult::default();
        let mut prior = ResolvedNode::default();
        prior.tables.insert("".into(), historical("same", writer));
        probe.versions.insert(src.clone(), (commit.into(), prior));
        let p = finalize_plan(
            derive_keys(&req, &BaseSnapshot::from(&base))?.0,
            &probe,
            &Map::new(),
            &Pricing::default(),
        )?;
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
