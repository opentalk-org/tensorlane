use super::*;
use crate::leases::VERSION;
use fg_logic::ir::{Name, Node, OpSpec};
use fg_model::ids::Key;

/// `t.y = f(x)`, passing secret `api` inside a list.
fn graph() -> GraphSpec {
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([1; 16]), "python", "m:f"), &["x"]);
    let Some(Node::Column { params, .. }) = g.nodes.values_mut().next() else { panic!() };
    params.insert("key".into(), Param::List(vec![Param::Secret("api".into())]));
    g
}

#[test]
fn preflight_checks() {
    let w = |gpu: f64, env: Option<&str>| {
        let json = serde_json::json!({"name": "w", "ops": [], "env": env, "cpu": 1.0, "gpu": gpu,
            "memory": "1GB", "count": 1, "hosts": []});
        serde_json::from_value::<WorkerDef>(json).unwrap()
    };
    let node = Offer { cpu: 4.0, gpu: 1.0, memory: 8 << 30, labels: vec![], version: VERSION.into() };
    let facts = |s: &[&str], nodes| Facts { secrets: s.iter().map(|s| s.to_string()).collect(), nodes };
    let run = |workers: &[WorkerDef], f: &Facts| check(&graph(), workers, f, VERSION, |d| d == "/here");
    // Every check runs in the one pass: a missing secret fails; a worker no node holds waits, saying why.
    let all = run(&[w(2.0, None)], &facts(&[], vec![node.clone()]));
    assert!(all.len() == 2 && failures(&all).unwrap().contains("secret \"api\""), "{all:?}");
    assert!(
        matches!(&all[1], Finding::Wait(w, why) if w == "w" && why.starts_with("gpu: needs 2")),
        "{all:?}"
    );
    let elsewhere = WorkerDef { hosts: vec!["no-such-node".into()], ..w(1.0, None) };
    let nowhere = run(&[elsewhere], &facts(&["api"], vec![node.clone()]));
    assert!(failures(&nowhere).unwrap().contains("no-such-node"), "no node may run it: it fails");
    assert_eq!(run(&[w(1.0, Some("/here"))], &facts(&["api"], vec![node.clone()])), []);
    let none = run(&[w(2.0, None)], &facts(&["api"], vec![]));
    assert!(matches!(&none[..], [Finding::Warn(_)]) && failures(&none).is_none(), "no node yet: a warning");
    let gone = run(&[w(1.0, Some("/gone"))], &facts(&["api"], vec![node]));
    assert!(failures(&gone).unwrap().contains("/gone"));
    let submit = fg_model::rpc::Submit { ir: graph().encode(), ..Default::default() };
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (c, _store) = rt.block_on(crate::leases::tests::coordinator());
    let err = rt.block_on(c.control(fg_model::rpc::Rpc::Run(Box::new(submit)), vec![])).unwrap_err();
    assert!(err.to_string().contains("secret \"api\"") && c.0.fleet.lock().unwrap().gens().is_empty());
}

#[test]
fn a_rows_rank_group_waits_only_when_the_cluster_cannot_hold_its_ranks() {
    let w = |count: u32| {
        let json = serde_json::json!({"name": "w", "ops": [{"op": "src", "graph": null}], "env": null,
            "cpu": 1.0, "gpu": 1.0, "memory": "", "count": count, "hosts": []});
        serde_json::from_value::<WorkerDef>(json).unwrap()
    };
    let stream = Param::Stream { table: "t".into(), column: None, fields: vec![] };
    let (op, params) =
        (OpSpec::new("src", Key([3; 16]), "python", "m:src"), [("s".to_owned(), stream)].into());
    let (constants, over, id_field, by) = (Key::default(), None, "k".to_owned(), None);
    let mut g = GraphSpec::default();
    g.nodes.insert(Name::Rows("u".into()), Node::Rows { op, params, constants, over, id_field, by });
    let one = Offer { cpu: 8.0, gpu: 1.0, memory: 8 << 30, labels: vec![], version: VERSION.into() };
    let facts = Facts { secrets: Default::default(), nodes: vec![one.clone(), one] };
    assert_eq!(check(&g, &[w(2)], &facts, VERSION, |_| true), [], "two ranks span two one-GPU nodes");
    let found = check(&g, &[w(3)], &facts, VERSION, |_| true);
    assert!(
        matches!(&found[..], [Finding::Wait(w, why)] if w == "w" && why.starts_with("capacity: 3 ranks")),
        "three do not fit: {found:?}"
    );
}

#[tokio::test]
async fn unstored_view_over_pending_column_plans_cleanly() {
    use fg_model::rpc::{Rpc, RunOptions, TableOptions};
    let (c, _store) = crate::leases::tests::coordinator().await;
    let batch = arrow_array::record_batch!(("id", Utf8, ["a"]), ("x", Int64, [1])).unwrap();
    c.control(Rpc::Define { table: "t".into(), options: TableOptions::default() }, vec![batch])
        .await
        .unwrap();
    let mut g = GraphSpec::default();
    g.column("t", "y", &OpSpec::new("f", Key([1; 16]), "python", "m:f"), &["x"]);
    g.nodes.insert(
        Name::View("v".into()),
        Node::View { sql: "SELECT _id, y FROM t".into(), params: "{}".into() },
    );
    let ir = g.encode();
    c.control(
        Rpc::DefineView {
            name: "v".into(),
            sql: "SELECT _id, y FROM t".into(),
            params: "{}".into(),
            ir: Some(ir.clone()),
        },
        vec![],
    )
    .await
    .unwrap();
    let plan = crate::facts::plan(&c.0.store, &c.0.catalog, &c.0.facts, &ir, Some(&RunOptions::default()))
        .await
        .expect("unstored view over pending column must not fail planning");
    assert!(plan.heads.contains_key("v"));
}

#[test]
fn unordered_multi_writer_and_bucket_readers_wait_for_commit() {
    use crate::jobs::Target;
    use fg_model::ids::TableId;
    use std::collections::{BTreeMap, BTreeSet};
    let op = |n: &str, b: u8| OpSpec::new(n, Key([b; 16]), "python", "m:f");
    let mut graph = GraphSpec::default();
    let w1 = Name::Writer { table: "ev".into(), source: "s1".into() };
    let w2 = Name::Writer { table: "ev".into(), source: "s2".into() };
    graph.nodes.insert(w1.clone(), Node::Writer { column: None, rank: Some(0) });
    graph.nodes.insert(w2.clone(), Node::Writer { column: None, rank: Some(1) });
    let by_rows = Name::Rows("ema".into());
    graph.nodes.insert(
        by_rows.clone(),
        Node::Rows {
            op: op("ema", 1),
            params: [("xs".into(), Param::Stream { table: "bars".into(), column: None, fields: vec![] })]
                .into(),
            constants: Key::default(),
            over: None,
            id_field: "id".into(),
            by: Some("ticker".into()),
        },
    );
    let rows_reading = |name: &str, src: &str, b: u8| {
        (
            Name::Rows(name.into()),
            Node::Rows {
                op: op(name, b),
                params: [("xs".into(), Param::Stream { table: src.into(), column: None, fields: vec![] })]
                    .into(),
                constants: Key::default(),
                over: None,
                id_field: "id".into(),
                by: None,
            },
        )
    };
    let (r_ev, n_ev) = rows_reading("sessions", "ev", 2);
    let (r_ema, n_ema) = rows_reading("signals", "ema", 3);
    graph.nodes.insert(r_ev.clone(), n_ev);
    graph.nodes.insert(r_ema.clone(), n_ema);
    let target = |table: &str, id: u64, names: Vec<Name>| Target {
        table: table.into(),
        t: TableId(id),
        names,
        recipes: vec![],
        also: vec![],
    };
    let targets = vec![
        target("ev", 1, vec![w1, w2]),
        target("ema", 2, vec![by_rows]),
        target("sessions", 3, vec![r_ev]),
        target("signals", 4, vec![r_ema]),
    ];
    let outputs = BTreeMap::from([("ev".into(), TableId(1)), ("ema".into(), TableId(2))]);
    let plan = crate::facts::Plan {
        graph,
        selection: Default::default(),
        heads: BTreeMap::new(),
        views: BTreeMap::new(),
    };
    let finite = crate::edges::later(&plan, &targets, &outputs, false);
    assert_eq!(
        finite,
        BTreeSet::from([targets[2].key(), targets[3].key()]),
        "readers of multi-writer and bucketed targets wait for commit in finite runs"
    );
    let follow = crate::edges::later(&plan, &targets, &outputs, true);
    assert!(follow.is_empty(), "follow runs keep streaming");
}
