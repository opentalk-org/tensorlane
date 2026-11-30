use {super::*, crate::ir::OpSpec, crate::ir::Target, fg_model::ids::Key};

/// A listed value `=n` over `streams`, or rows `n` over `over` streaming `streams`.
fn op(g: &mut GraphSpec, n: &str, over: Option<&str>, streams: &[&str]) {
    if let Some(v) = n.strip_prefix('=') {
        return g.value(v, &OpSpec::new(v, Key([2; 16]), "py", v), streams);
    }
    let (op, over) = (OpSpec::new(n, Key([1; 16]), "py", n), over.map(Into::into));
    let s = |t: &&str| (t.to_string(), Param::Stream { table: t.to_string(), column: None, fields: vec![] });
    let (params, constants, id_field) = (streams.iter().map(s).collect(), Key::default(), "id".into());
    g.nodes.insert(Name::Rows(n.into()), Node::Rows { op, params, constants, over, id_field, by: None });
    g.targets.insert(Target::Table(n.into()));
}

/// Rows `a` initialized from value `val` over `s`, or (`!init`) `val` over loop member `a`.
fn waits(g: &mut GraphSpec, init: bool) {
    op(g, "=val", None, &[if init { "s" } else { "a" }]);
    [("a", "b"), ("b", "a")].iter().for_each(|(n, s)| op(g, n, None, &[s]));
    let Some(Node::Rows { params, .. }) = g.nodes.get_mut(&Name::Rows("a".into())) else { panic!() };
    params.extend(init.then(|| ("init".into(), Param::Value { value: "val".into(), fields: vec![] })));
}

#[test]
fn follow_and_loop_refusals() {
    type Case = (fn(&mut GraphSpec), bool, (&'static [&'static str], bool, bool), &'static str);
    let cases: [Case; 9] = [
        (|_| {}, true, (&["s"], false, false), ""),
        (|_| {}, true, (&["s", "s"], false, false), "view v uses a join of two live inputs over"),
        (|_| {}, true, (&["s"], true, false), "view v uses a window function over endless"),
        (|_| {}, true, (&["s"], false, true), "view v uses LIMIT over endless op output"),
        (|g| op(g, "=val", None, &["s"]), true, (&["s"], false, false), "val waits for s to complete"),
        (|g| op(g, "r", None, &["r"]), false, (&["s"], false, false), "r streams its own live output"),
        (|g| op(g, "e", Some("e"), &[]), true, (&["s"], false, false), "e expands its own rows live"),
        (|g| waits(g, true), true, (&["s"], false, false), "a is initialized from value val"),
        (|g| waits(g, false), false, (&["s"], false, false), "val waits for a"),
    ];
    for (i, (change, follow, (tables, window, limit), want)) in cases.into_iter().enumerate() {
        let (mut g, mut views, mut sql) = (GraphSpec::default(), BTreeMap::new(), BTreeMap::new());
        op(&mut g, "s", None, &["x"]);
        change(&mut g);
        let joined: Vec<String> = tables.iter().map(|t| t.to_string()).collect();
        g.view("v", "");
        views.insert("v".to_string(), joined.iter().cloned().collect());
        sql.insert("v".to_string(), ViewSql { joined, window, limit });
        let loops = crate::loops::components(&g, &views);
        let got = check(&g, &g.select(), follow, &loops, &views, &sql).err().map(|e| e.to_string());
        let got = got.unwrap_or_default();
        assert!(got.starts_with(want) && got.is_empty() == want.is_empty(), "case {i}: {got:?}");
    }
}
