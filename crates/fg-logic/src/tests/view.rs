use super::*;
use crate::ir::{OpSpec, Param, Target};
use fg_model::ids::Key;

fn op(name: &str) -> OpSpec {
    OpSpec::new(name, Key([name.len() as u8; 16]), "python", name)
}

#[test]
fn view_inputs_resolve_to_listed_producer_edges() {
    let mut g = GraphSpec::default();
    g.column("t", "d", &op("double"), &["x"]);
    g.write("m", "s");
    g.view("v", "SELECT * FROM t JOIN m USING (id) JOIN e USING (id)");
    g.targets.remove(&Target::Table("m".into()));
    let reads = [("v".into(), ["e", "m", "t"].map(String::from).into())].into();
    let got = inputs(&g, &g.select(), "v", &reads);
    let d = Name::Column { table: "t".into(), column: "d".into() };
    assert_eq!(got, Inputs { live: vec![d], committed: ["e", "m", "t"].map(String::from).into() });
}

#[test]
fn graph_selection_expands_groups() {
    let (mut g, c) = (GraphSpec::default(), |c: &str| Name::Column { table: "t".into(), column: c.into() });
    let x = [("x".into(), Param::Column { column: "x".into(), fields: vec![] })].into();
    let inner =
        Node::Column { op: op("inner"), params: x, constants: Key::default(), store: Store::Unstored };
    g.nodes.insert(c("u"), inner);
    for (col, arg) in [("out", "u"), ("mid", "x"), ("out2", "mid"), ("other", "x")] {
        g.column("t", col, &op(col), &[arg]);
    }
    g.targets.retain(|t| matches!(t, Target::Column { column, .. } if column == "out" || column == "out2"));
    let mut sel = g.select();
    assert_eq!((&sel.run, &sel.read), (&[c("out"), c("out2"), c("u")].into(), &[c("mid")].into()));
    let groups = [("grp".into(), [c("out2"), c("mid"), c("other")].into())].into();
    expand_groups(&g, &groups, &mut sel);
    assert_eq!((sel.run, sel.read), ([c("out"), c("out2"), c("u"), c("mid")].into(), [].into()));
}

#[test]
fn zset_aggregates_and_upserts() {
    use Agg::*;
    let cases = [("count", Weighted), ("SUM", Weighted), ("regr_slope", Weighted), ("Max", Extreme)];
    for (name, want) in cases.into_iter().chain([("median", Recompute), ("my_udaf", Recompute)]) {
        assert_eq!(agg(name, false), want, "{name}");
    }
    assert_eq!(agg("count", true), Distinct);
    assert_eq!(upsert(Some(1), Some(2)), [(1, -1), (2, 1)]);
    assert_eq!((upsert(Some(1), None), upsert(Some(3), Some(3))), (vec![(1, -1)], vec![]));
}

#[test]
fn target_writer_selects_only_targeted_writer_and_unstored_deps() {
    let mut g = GraphSpec::default();
    let rows_a = Node::Rows {
        op: op("gen_a"),
        params: Default::default(),
        constants: Key::default(),
        over: None,
        id_field: "id".into(),
        by: None,
    };
    let rows_b = Node::Rows {
        op: op("gen_b"),
        params: Default::default(),
        constants: Key::default(),
        over: None,
        id_field: "id".into(),
        by: None,
    };
    g.nodes.insert(Name::Rows("_a".into()), rows_a);
    g.nodes.insert(Name::Rows("_b".into()), rows_b);
    g.write("out", "_a");
    g.write("out", "_b");
    g.targets = [Target::Writer { table: "out".into(), source: "_a".into() }].into();

    let sel = g.select_stored(|t| t == "out", &Default::default());
    let want_run: BTreeSet<Name> =
        [Name::Writer { table: "out".into(), source: "_a".into() }, Name::Rows("_a".into())].into();
    assert_eq!(sel.run, want_run, "only targeted writer and its unstored upstream run");
    assert!(sel.read.is_empty(), "sibling writer and its upstream are not selected");
}
