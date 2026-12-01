use super::*;
use {crate::ir::BatchSpec, crate::ir::OpSpec, fg_model::ids::Key, fg_model::rpc::Slice};

fn op(name: &str, k: u8) -> OpSpec {
    OpSpec::new(name, Key([k; 16]), "python", name)
}

fn rows(g: &mut GraphSpec, n: &str, over: Option<&str>, by: Option<&str>, stream: Option<&str>) {
    let s = stream.map(|t| ("s".into(), Param::Stream { table: t.into(), column: None, fields: vec![] }));
    let (over, by, params) = (over.map(Into::into), by.map(Into::into), s.into_iter().collect());
    let (op, constants, id_field) = (op("gen", 5), Key::default(), "id".into());
    g.nodes.insert(Name::Rows(n.into()), Node::Rows { op, params, constants, over, id_field, by });
}

/// `t.c` batched by the cost of an unknown column `n`; or `m` copies `t` and `u`, typed apart.
fn costly(g: &mut GraphSpec, f: &mut Facts, cost: bool) {
    let mut op = op("cost", 6);
    op.exec.batch =
        cost.then(|| BatchSpec { max_items: 8, max_cost: None, cost: Some("n".into()), max_wait_ms: 0 });
    g.column("t", "c", &op, &["x"]);
    let ty = |s: &str, t: &str| (s.to_string(), vec![("x".to_string(), t.to_string())]);
    g.write("m", "t");
    g.write("m", if cost { "t" } else { "u" });
    f.schemas = [ty("t", "Int64"), ty("u", "Utf8")].into();
}

#[test]
fn shape_refusal_rules() {
    type Change = fn(&mut GraphSpec, &mut RunOptions, &mut Facts);
    let cases: [(Change, &str); 14] = [
        (|_, o, _| o.keep = vec!["double".into()], ""),
        (|_, o, _| (o.keep, o.refresh) = (vec!["double".into()], vec!["double".into()]), "op double is both"),
        (|_, o, _| o.keep = vec!["nope".into()], "keep names op nope"),
        (|_, o, f| (o.keep, f.outputs) = (vec!["double".into()], [].into()), "op double has no earlier"),
        (|_, o, _| o.refresh = vec!["nope".into()], "refresh names op nope"),
        (
            |_, o, _| {
                o.slices = vec![Slice {
                    op: "double".into(),
                    sql: "".into(),
                    params: "".into(),
                    rows: Default::default(),
                }]
            },
            "op double",
        ),
        (|g, _, _| rows(g, "y", None, None, None), ""),
        (|g, _, _| rows(g, "y", Some("t"), None, None), "y.result() needs one call's return value, but y is"),
        (|g, _, _| rows(g, "y", None, Some("k"), None), "written by a by= op"),
        (|g, _, _| g.write("y", "t"), "written by writers"),
        (|g, _, f| costly(g, f, true), "op cost batches by cost column n"),
        (|g, _, f| costly(g, f, false), "the writers t and u of m"),
        (
            |g, _, f| {
                costly(g, f, false);
                f.schemas.insert("u".into(), vec![("x".into(), "Float64".into())]); // int and float widen
            },
            "",
        ),
        (|g, _, _| [("a", "b"), ("b", "a")].iter().for_each(|(t, s)| g.write(t, s)), "table a copies itself"),
    ];
    for (i, (change, want)) in cases.iter().enumerate() {
        let (mut g, mut o, mut f) = (GraphSpec::default(), RunOptions::default(), Facts::default());
        g.column("t", "d", &op("double", 1), &["x"]);
        g.value("v", &op("total", 2), &[]);
        let Some(Node::Value { params, .. }) = g.nodes.get_mut(&Name::Value("v".into())) else { panic!() };
        params.insert("r".into(), Param::Result { table: "y".into(), fields: vec![] });
        f.outputs = [(Name::Column { table: "t".into(), column: "d".into() }, Key([9; 16]))].into();
        change(&mut g, &mut o, &mut f);
        let got = check(&g, &g.select(), &o, &f).err().map(|e| e.to_string()).unwrap_or_default();
        assert!(got.contains(want) && got.is_empty() == want.is_empty(), "case {i}: {got:?}");
    }
}
