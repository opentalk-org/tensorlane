use super::*;

fn op(name: &str) -> OpSpec {
    OpSpec { name: name.into(), op_key: Key([name.len() as u8; 16]), lang: "py".into(), entry: name.into() }
}

/// `t.c` is a column, `m<t` a writer, `=v` a value, any other word a view.
fn name(s: &str) -> Name {
    match (s.split_once('.'), s.split_once('<'), s.strip_prefix('=')) {
        (Some((t, c)), ..) => Name::Column { table: t.into(), column: c.into() },
        (_, Some((t, src)), _) => Name::Writer { table: t.into(), source: src.into() },
        (.., Some(v)) => Name::Value(v.into()),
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
    let cases = [
        // targets, run, read
        ("t.d", "t.d", ""),
        ("t.e", "t.e", "t.d"),
        ("t.f", "t.f t.u", ""), // the unstored prerequisite runs inside its consumer
        ("t.e t.d", "t.d t.e", ""),
        ("t", "t.d t.e t.f t.u", ""),
        ("m w", "m<t w", "t.d t.e t.f"),
        ("=v", "=v", "t.d t.e t.f"),
    ];
    for (targets, run, read) in cases {
        let mut g = defs.clone();
        g.targets = set(targets, target);
        let (sel, want) = (g.select(), (set(run, name), set(read, name)));
        assert_eq!((sel.run, sel.read), want, "{targets}");
    }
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
    assert_eq!(g.deps(&name("t.u")), [name("t._fff071e8a7bb5123b754040b77ab8d46")]);
    let lease = LeaseSpec { graph: g, names: vec![name("t.y")] };
    assert_eq!(LeaseSpec::decode(&lease.encode()).unwrap(), lease);
}
