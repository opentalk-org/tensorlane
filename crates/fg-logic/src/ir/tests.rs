use super::*;

#[rustfmt::skip]
fn op(name: &str) -> OpSpec {
    OpSpec { name: name.into(), op_key: Key([name.len() as u8; 16]), lang: "py".into(), entry: name.into() }
}

/// `t.c` is a column, `m<t` a writer, `=v` a value, any other word a view.
#[rustfmt::skip]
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
    #[rustfmt::skip]
    let u = Node::Column { op: op("u"), args: vec![Arg::Column("x".into())], store: Store::Unstored };
    defs.nodes.insert(name("t.u"), u);
    defs.value("v", &op("total"), &["t"]);
    defs.write("m", "t");
    defs.view("w", "SELECT _id, x FROM t");
    #[rustfmt::skip]
    let cases = [ // targets, run, read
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
}
