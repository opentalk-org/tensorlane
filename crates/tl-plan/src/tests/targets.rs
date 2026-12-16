use crate::CacheRule;
use crate::{cache_rules, planning::closure, resolve_targets};
use tl_core::{Map, Result, Set};
use tl_graph::{
    CallSpec, ComputeShape, DesiredGraph, Field, InputRef, InputSpec, LoopBindings, NodeId, OpKind, OpNode,
    PersistMode, PortRef, Runtime, SourceMap, TargetPort, TypeSpec,
};

fn compute(shape: ComputeShape, symbol: &str) -> OpKind {
    OpKind::Compute {
        shape,
        runtime: Runtime::Python,
        call: Box::new(CallSpec { file: "ops/train.py".into(), symbol: symbol.into(), ..Default::default() }),
    }
}
#[derive(Default)]
struct Pipeline {
    graph: DesiredGraph,
    map: SourceMap,
}
impl Pipeline {
    fn insert(&mut self, hash: &str, kind: OpKind, inputs: &[&InputRef]) -> InputRef {
        let call = match &kind {
            OpKind::Compute { call, .. } => Some(format!("{}:{}", call.file, call.symbol)),
            _ => None,
        };
        let id = self
            .graph
            .insert(OpNode {
                id: NodeId::default(),
                kind,
                inputs: inputs.iter().enumerate().map(|(i, r)| (i.to_string(), (*r).clone())).collect(),
                outputs: Map::from([(String::new(), vec![Field::new("x", TypeSpec::Int)])]),
                op_hash: hash.into(),
                actors: vec![],
                persist: PersistMode::Stored,
                hints: Map::new(),
            })
            .unwrap();
        if let Some(name) = call {
            self.map.ops.entry(name).or_default().insert(id.clone());
        }
        InputRef { node: id, ..Default::default() }
    }
    fn targets(&self, path: &str) -> Result<Vec<TargetPort>> {
        resolve_targets(&self.graph, &self.map, &[path.into()])
    }
    fn rules(&self, old: &Self, path: &str, commands: &str) -> Result<Vec<CacheRule>> {
        cache_rules(commands, &self.graph, &self.map, Some((&old.graph, &old.map)), &self.targets(path)?)
    }
    fn table(&self, path: &str) -> &PortRef {
        &self.map.tables[path]
    }
    fn named(&mut self, path: &str, r: &InputRef) {
        self.map.tables.insert(path.into(), PortRef { row: r.clone(), ..Default::default() });
    }
}
fn pipeline(version: &str) -> Pipeline {
    use ComputeShape::{Map1To1, Reduce, Source};
    let mut p = Pipeline::default();
    let data = p.insert("root", OpKind::Input(InputSpec::Editable), &[]);
    p.named("prep.tlane:data", &data);
    let temp = p.insert(&format!("temp.{version}"), compute(Map1To1, "decode"), &[&data]);
    let extra = p.insert(&format!("extra.{version}"), compute(Map1To1, "unused"), &[&data]);
    let out = p.insert(&format!("out.{version}"), compute(Map1To1, "score"), &[&data, &temp]);
    let clips = PortRef {
        row: data.clone(),
        columns: Map::from([
            ("raw".into(), data.at(0)),
            ("temp".into(), temp),
            ("hidden".into(), extra),
            ("score".into(), out.clone()),
        ]),
        temp: Set::from(["temp".into(), "hidden".into()]),
        ..Default::default()
    };
    p.map.tables.insert("prep.tlane:clips".into(), clips.clone());
    p.map.tables.insert("train.tlane:alias.clips".into(), clips);
    let summary = p.insert("sum", compute(Reduce, "sum"), &[&out]);
    p.named("train.tlane:summary", &summary);
    let other = p.insert(&format!("other.{version}"), compute(Source, "source"), &[]);
    p.named("side.tlane:other", &other);
    p.named("prep.tlane:side.other", &other);
    p
}

#[test]
fn explicit_scope_projects_only_required_ports() {
    let p = pipeline("v1");
    assert!(resolve_targets(&p.graph, &p.map, &[]).is_err());
    for bad in [
        "clips",
        "prep.tlane:",
        "../prep.tlane:clips",
        "/prep.tlane:clips",
        "prep.tlane:missing",
        "missing.tlane",
        "prep.tlane:clips.bad",
        "prep.tlane:clips[Bad]",
    ] {
        assert!(p.targets(bad).is_err(), "{bad}");
    }
    let table = p.table("prep.tlane:clips");
    let score = table.columns["score"].target();
    let requested = p.targets("prep.tlane:clips").unwrap();
    assert_eq!(requested, [table.row.target(), score.clone()]);
    assert_eq!(requested, p.targets("prep.tlane").unwrap());
    assert_eq!(requested, p.targets("train.tlane:alias.clips").unwrap());
    assert_eq!(p.targets("train.tlane:alias.clips.score").unwrap(), std::slice::from_ref(&score));
    assert_eq!(
        closure(&p.graph, &[score]).unwrap(),
        [table.row.node.clone(), table.columns["temp"].node.clone(), table.columns["score"].node.clone()]
    );
    assert_eq!(p.targets("train.tlane").unwrap(), [p.table("train.tlane:summary").row.target()]);
}

#[test]
fn typed_multi_output_and_alias_projection() {
    let mut p = Pipeline::default();
    let op = p.insert("train", compute(ComputeShape::Source, "train"), &[]);
    p.graph.nodes.get_mut(&op.node).unwrap().outputs =
        Map::from([("Metric".into(), vec![]), ("Checkpoint".into(), vec![])]);
    p.named("train.tlane:events", &op);
    let metrics = InputRef { port: Some("Metric".into()), ..op.clone() };
    p.named("train.tlane:scores", &metrics);
    let paths = vec!["train.tlane:events[Metric]".into(), "train.tlane:scores".into()];
    assert_eq!(resolve_targets(&p.graph, &p.map, &paths).unwrap(), [metrics.target()]);
    assert!(p.targets("train.tlane:scores[Checkpoint]").is_err());
    assert!(p.targets("train.tlane:events[Missing]").is_err());
}

#[test]
fn ordered_keep_refresh_undo_and_sql_quoting() {
    let (a, b) = (pipeline("v1"), pipeline("v2"));
    let rules = b
        .rules(
            &a,
            "train.tlane:summary",
            r#"KEEP ops/train.py:decode, prep.tlane:clips.score;
        REFRESH prep.tlane:clips.score WHERE note IN (SELECT 'don''t;split' FROM errors) /* ; */;
        UNREFRESH prep.tlane:clips.score WHERE score < 2; UNKEEP ops/train.py:score;"#,
        )
        .unwrap();
    for (i, col) in ["temp", "score"].into_iter().enumerate() {
        let CacheRule::Keep { node, base, wildcard: false } = &rules[i] else { panic!() };
        assert_eq!(node, &b.table("prep.tlane:clips").columns[col].node);
        assert_eq!(base, &a.table("prep.tlane:clips").columns[col].node);
    }
    let score = &b.table("prep.tlane:clips").columns["score"].node;
    assert!(
        matches!(&rules[2],CacheRule::Refresh(n,Some(sql)) if n==score && sql=="note IN (SELECT 'don''t;split' FROM errors) /* ; */")
    );
    assert!(matches!(&rules[3],CacheRule::Unrefresh(n,Some(sql)) if n==score && sql=="score < 2"));
    assert!(rules[4..].iter().any(|r| matches!(r,CacheRule::Unkeep(hash) if hash=="out.v1")));
    assert!(rules[4..].iter().any(|r| matches!(r,CacheRule::Unkeep(hash) if hash=="out.v2")));
}

#[test]
fn cache_stays_in_closure_and_rejects_bad_selectors() {
    let (a, b) = (pipeline("v1"), pipeline("v2"));
    let run = |s| b.rules(&a, "train.tlane:summary", s);
    for command in [
        "",
        "KEEP",
        "DROP *",
        "KEEP decode",
        "KEEP ops/train.py:source",
        "KEEP prep.tlane:clips.hidden",
        "KEEP train.tlane:summary",
        "KEEP ops/train.py:decode,",
        "REFRESH *",
        "UNREFRESH * WHERE true",
        "REFRESH side.tlane:other",
        "REFRESH summary",
        "REFRESH train.tlane:summary WHERE",
        "REFRESH train.tlane:summary WHERE 'oops",
        "REFRESH train.tlane:summary WHERE a /*",
        "REFRESH train.tlane:summary WHERE a; DELETE FROM t",
    ] {
        assert!(run(command).is_err(), "accepted {command}");
    }
    for cmd in ["KEEP *", "keep ops/*.py:*", "KEEP ops/train.py:*"] {
        let rules = run(cmd).unwrap();
        assert_eq!(rules.len(), 2, "{cmd}");
        for r in rules {
            let CacheRule::Keep { node, base, wildcard: true } = r else { panic!() };
            assert!(matches!(b.graph.nodes[&node].op_hash.as_str(), "out.v2" | "temp.v2"));
            assert_eq!(a.graph.nodes[&base].op_hash, b.graph.nodes[&node].op_hash.replace("v2", "v1"));
        }
    }
    let all = run("UNREFRESH *").unwrap();
    let ids = closure(&b.graph, &b.targets("train.tlane:summary").unwrap()).unwrap();
    assert_eq!(all.len(), ids.len());
    assert!(all.iter().all(|rule| matches!(rule,CacheRule::Unrefresh(id,None) if ids.contains(id))));
}

#[test]
fn unknown_base_never_pairs_unrelated_calls() {
    let mut a = Pipeline::default();
    let old = a.insert("other", compute(ComputeShape::Source, "other"), &[]);
    a.named("v.tlane:old", &old);
    let mut b = Pipeline::default();
    let new = b.insert("new", compute(ComputeShape::Source, "new"), &[]);
    b.named("v.tlane:new", &new);
    assert!(b.rules(&a, "v.tlane:new", "KEEP ops/train.py:new").is_err());
    let rules = b.rules(&a, "v.tlane:new", "KEEP *").unwrap();
    assert!(
        matches!(&rules[0],CacheRule::Keep{node,base,wildcard:true} if node==&new.node&&base==&NodeId::default())
    );
}

#[test]
fn keep_discovers_calls_inside_encapsulated_loop() {
    fn pipeline(version: &str) -> (Pipeline, NodeId) {
        let mut p = Pipeline::default();
        let inner = p.insert(version, compute(ComputeShape::ManyToMany, "trainer"), &[]);
        let kind = OpKind::Loop {
            body: Box::new(std::mem::take(&mut p.graph)),
            stop_cond: None,
            max_iters: Some(3),
            bindings: LoopBindings::default(),
        };
        let root = p.insert(&format!("loop.{version}"), kind, &[]);
        p.named("train.tlane:rl", &root);
        (p, inner.node)
    }
    let ((a, id1), (b, id2)) = (pipeline("1"), pipeline("2"));
    assert!(b.rules(&a, "train.tlane:rl", "KEEP train.tlane:rl").is_err());
    let rules = b.rules(&a, "train.tlane:rl", "KEEP ops/train.py:trainer").unwrap();
    assert!(matches!(&rules[0],CacheRule::Keep{node,base,wildcard:false} if node==&id2&&base==&id1));
}

#[test]
fn keep_validates_historical_shape_before_rekeying() {
    let mut a = Pipeline::default();
    let old = a.insert("v1", compute(ComputeShape::Reduce, "f"), &[]);
    a.named("t.tlane:out", &old);
    let mut b = Pipeline::default();
    let new = b.insert("v2", compute(ComputeShape::Expand1ToN, "f"), &[]);
    b.named("t.tlane:out", &new);
    let err = b.rules(&a, "t.tlane:out", "KEEP t.tlane:out").unwrap_err();
    assert!(err.to_string().contains("shape"), "{err}");
    let rules = b.rules(&a, "t.tlane:out", "KEEP *").unwrap();
    assert!(
        matches!(&rules[0],CacheRule::Keep{node,base,wildcard:true} if node==&new.node&&base==&NodeId::default())
    );
}
