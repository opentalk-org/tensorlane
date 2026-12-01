use super::*;

fn op(name: &str) -> OpSpec {
    OpSpec::new(name, Key([name.len() as u8; 16]), "py", name)
}

/// `t.c` is a column, `m<t` a writer, `=v` a value, `*r` an op's rows, any other word a view.
fn name(s: &str) -> Name {
    match (s.split_once('.'), s.split_once('<'), s.strip_prefix('='), s.strip_prefix('*')) {
        (Some((t, c)), ..) => Name::Column { table: t.into(), column: c.into() },
        (_, Some((t, src)), ..) => Name::Writer { table: t.into(), source: src.into() },
        (_, _, Some(v), _) => Name::Value(v.into()),
        (.., Some(r)) => Name::Rows(r.into()),
        _ => Name::View(s.into()),
    }
}

/// `t.c` targets a column, `=v` a value, any other word a table.
fn target(s: &str) -> Target {
    match name(s) {
        Name::Column { table, column } => Target::Column { table, column },
        Name::Value(v) => Target::Value(v),
        _ => Target::Table(s.into()),
    }
}

fn set<T: Ord>(s: &str, f: fn(&str) -> T) -> BTreeSet<T> {
    s.split_whitespace().map(f).collect()
}

#[test]
fn selection_expands_unstored_and_stops_at_stored() {
    let mut defs = GraphSpec::default();
    defs.column("t", "d", &op("double"), &["x"]);
    defs.column("t", "e", &op("plus"), &["d"]);
    defs.column("t", "f", &op("f"), &["u"]);
    let x = [("x".into(), Param::Column { column: "x".into(), fields: vec![] })].into();
    let u = Node::Column { op: op("u"), params: x, constants: Key::default(), store: Store::Unstored };
    defs.nodes.insert(name("t.u"), u);
    defs.value("v", &op("total"), &["t"]);
    defs.write("m", "t");
    defs.view("w", "SELECT _id, x FROM t");
    let (col, d) = (|c: &str| Param::Column { column: c.into(), fields: vec![] }, Key::default());
    let params = [("a".into(), col("d")), ("b".into(), col("u"))].into();
    let (over, id_field) = (Some("t".into()), String::new());
    let rows = Node::Rows { op: op("ex"), params, constants: d, over, id_field, by: None };
    defs.nodes.insert(name("*r"), rows);
    let cases = [
        // targets, run, read
        ("t.d", "t.d", ""),
        ("t.e", "t.e", "t.d"),
        ("t.f", "t.f t.u", ""), // the unstored prerequisite runs inside its consumer
        ("t.e t.d", "t.d t.e", ""),
        ("t", "t.d t.e t.f t.u", ""),
        ("m w", "m<t w", "t.d t.e t.f"),
        ("=v", "=v", "t.d t.e t.f"),
        ("r", "*r t.u", "t.d"), // an expansion reads the columns of its `over` table
    ];
    for (targets, run, read) in cases {
        let mut g = defs.clone();
        g.targets = set(targets, target);
        let (sel, want) = (g.select(), (set(run, name), set(read, name)));
        assert_eq!((sel.run, sel.read), want, "{targets}");
    }
    let mut g = defs.clone();
    (g.targets, _) = (set("r.y", target), g.column("r", "y", &op("double"), &["a"]));
    assert_eq!((g.select().run, g.select().read), (set("r.y", name), set("", name)));
    let sel = g.select_stored(|t| t != "r", &Default::default());
    assert_eq!(
        (sel.run, sel.read),
        (set("r.y *r t.u", name), set("t.d", name)),
        "a never stored producer runs"
    );
    g.column("m", "z", &op("double"), &["x"]);
    g.targets = set("m.z", target);
    let sel = g.select_stored(|t| t != "m", &Default::default());
    assert_eq!(
        (sel.run, sel.read),
        (set("m.z m<t", name), set("t.d t.e t.f", name)),
        "and a never stored writer"
    );
    // A view reads its tables' never stored producers too (a column of `Table.of(T)`, K13).
    let mut g = defs.clone();
    g.view("o", "SELECT * FROM m WHERE __fg_type = 'T'");
    (g.targets, _) = (set("o.z", target), g.column("o", "z", &op("double"), &["x"]));
    let reads = [("o".to_owned(), set("m", str::to_owned))].into();
    let sel = g.select_stored(|t| t != "m" && t != "o", &reads);
    assert_eq!((sel.run, sel.read), (set("o.z o m<t", name), set("t.d t.e t.f", name)), "{reads:?}");
    let sel = g.select_stored(|t| t != "o", &reads);
    assert_eq!((sel.run, sel.read), (set("o.z o", name), set("m<t", name)), "a stored one is read");
    let mut g = defs.clone();
    (g.targets, g.groups) = (set("t.e", target), [("g".into(), set("t.d t.e", name))].into());
    assert_eq!((g.select().run, g.select().read), (set("t.d t.e", name), set("", name)), "inner steps run");
    let Some(Node::Column { op: class, .. }) = g.nodes.get_mut(&name("t.d")) else { unreachable!() };
    class.init = [("k".into(), Param::Secret("s".into()))].into(); // a class op's init arguments travel
    assert_eq!(GraphSpec::decode(&g.encode()).unwrap(), g);
    g.column("m", "y", &op("double"), &["x"]);
    (g.targets, g.groups) = (set("m.y", target), [("g".into(), set("m.y m<t", name))].into());
    let want = (set("m<t m.y", name), set("t.d t.e t.f", name));
    assert_eq!((g.select().run, g.select().read), want, "a member column runs its table's member writer");
}

#[test]
fn ir_is_canonical() {
    let steps: [&dyn Fn(&mut GraphSpec); 5] = [
        &|g| g.column("t", "y", &op("double"), &["x"]),
        &|g| g.view("v1", "SELECT _id, x FROM t"),
        &|g| g.write("merged", "a"),
        &|g| g.write("merged", "b"),
        &|g| g.value("n", &op("count"), &["t", "merged"]),
    ];
    let (mut a, mut b) = (GraphSpec::default(), GraphSpec::default());
    steps.iter().for_each(|f| f(&mut a));
    steps.iter().rev().for_each(|f| f(&mut b));
    assert_eq!(a.encode(), b.encode());
    assert_eq!(GraphSpec::decode(&a.encode()).unwrap(), a);
    let spaced = [b" ", &a.encode()[..]].concat();
    assert!(GraphSpec::decode(&spaced).is_err(), "only canonical bytes");
    assert!(GraphSpec::decode(b"{}").is_err());
    // Python's `bind.graph_ir` writes the same bytes; a call keeps its parameters and constants.
    let golden = include_str!("testdata/ir.json").trim_end().as_bytes();
    let g = GraphSpec::decode(golden).unwrap();
    let Some(Node::Column { params, constants, .. }) = g.nodes.get(&name("t.y")) else { panic!() };
    let path = |p: &Param| match p {
        Param::Column { column: c, fields } | Param::Value { value: c, fields } => {
            [std::slice::from_ref(c), &fields[..]].concat()
        }
        _ => vec![],
    };
    let read: Vec<String> = g.nodes[&name("t.y")].leaves().into_iter().map(|p| path(p).join(".")).collect();
    assert_eq!(read, ["x.a", "é", "z", "total.n"]);
    let mut other = g.clone();
    let Some(Node::Column { constants: c, .. }) = other.nodes.get_mut(&name("t.y")) else { panic!() };
    (c.0[0] ^= 1, assert!(params.len() == 5 && constants != c));
    assert_ne!(other.encode(), g.encode(), "calls that differ only in a constant differ");
    assert_eq!(g.deps(&name("t.u")), [name("t._8c8d5c34efef9ddeee182727b5cbea36")]);
    let lease = LeaseIr { graph: g, run: vec![name("t.y")], read: vec![name("t.u")] };
    assert_eq!(LeaseIr::decode(&lease.encode()).unwrap(), lease);
}

#[test]
fn a_value_over_one_column_depends_on_that_column_only() {
    let f = OpSpec::new("f", Key([1; 16]), "python", "m:f");
    let mut g = GraphSpec::default();
    g.column("t", "y", &f, &["x"]);
    g.column("t", "z", &f, &["x"]);
    g.value("whole", &f, &["t"]);
    g.value("total", &f, &["t"]);
    let Some(Node::Value { params, .. }) = g.nodes.get_mut(&Name::Value("total".into())) else { panic!() };
    params.insert("t".into(), Param::Stream { table: "t".into(), column: Some("y".into()), fields: vec![] });
    assert_eq!(g.deps(&Name::Value("whole".into())), [name("t.y"), name("t.z")], "the whole table");
    assert_eq!(g.deps(&Name::Value("total".into())), [name("t.y")], "t.y, not t.z");
    let Some(Node::Column { params, .. }) = g.nodes.get_mut(&name("t.z")) else { panic!() };
    params.insert("v".into(), Param::Value { value: "total".into(), fields: vec![] });
    g.targets = [Target::Column { table: "t".into(), column: "z".into() }].into();
    let run: Vec<Name> = g.select().run.into_iter().collect();
    assert_eq!(run, [name("t.z"), Name::Value("total".into())], "a value its consumer takes runs with it");
}

impl GraphSpec {
    /// `select_stored` with every table stored.
    pub(crate) fn select(&self) -> Selection {
        self.select_stored(|_| true, &Default::default())
    }
}
