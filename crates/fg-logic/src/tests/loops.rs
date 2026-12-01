use super::*;
use crate::ir::{OpSpec, Param};
use crate::order::{Yields, bucket};
use crate::shape::{By, Cache, Context, Exec, OpPlan, Region, Split, ViewKind, plan};

fn op(name: &str, k: u8) -> OpSpec {
    OpSpec::new(name, Key([k; 16]), "python", name)
}

/// Rows `n` of an op over `over`, by `by`, streaming `streams`.
fn rows(g: &mut GraphSpec, n: &str, over: Option<&str>, by: Option<&str>, streams: &[&str]) {
    let stream =
        |t: &&str| (t.to_string(), Param::Stream { table: t.to_string(), column: None, fields: vec![] });
    let (over, by, params) = (over.map(Into::into), by.map(Into::into), streams.iter().map(stream).collect());
    let (op, constants, id_field) = (op(n, n.len() as u8), Key::default(), "id".into());
    g.nodes.insert(Name::Rows(n.into()), Node::Rows { op, params, constants, over, id_field, by });
}

/// `a` streams `b`, `v`, `x` and `z`; `b` expands `a`; `c` reads `b`; `w` copies `a`; `v` reads `w`.
fn looped() -> (GraphSpec, BTreeMap<String, BTreeSet<String>>) {
    let mut g = GraphSpec::default();
    rows(&mut g, "a", None, None, &["b", "v", "x", "z"]);
    rows(&mut g, "b", Some("a"), None, &[]);
    rows(&mut g, "c", None, None, &["b"]);
    g.write("w", "a");
    g.view("v", "SELECT * FROM w");
    g.column("a", "d", &op("double", 1), &["y"]);
    (g, [("v".into(), ["w".into()].into())].into())
}

#[test]
fn plan_by_shape() {
    use {Cache as C, Exec::*, Region::*};
    let mut g = GraphSpec::default();
    g.column("t", "d", &op("double", 1), &["x"]);
    rows(&mut g, "r", None, None, &["t"]);
    rows(&mut g, "e", Some("t"), None, &[]);
    rows(&mut g, "b", None, Some("k"), &["t"]);
    g.write("w", "t");
    g.view("sv", "");
    let views = [("sv".into(), ViewKind::SetBased)].into();
    let ctx = Context { views, ranks: [("r".into(), 4)].into(), buckets: 8, loops: vec![] };
    let bucket = |by| Split::Bucket { by, buckets: 8 };
    let cases = [
        (Name::Column { table: "t".into(), column: "d".into() }, Split::PerRow, Cell, C::Cells, Worker),
        (Name::Rows("r".into()), Split::Group(4), Range, C::Chain, Worker),
        (Name::Rows("e".into()), Split::PerRow, Children, C::Entries, Worker),
        (Name::Rows("b".into()), bucket(By::Column("k".into())), Range, C::Chain, Worker),
        (Name::Writer { table: "w".into(), source: "t".into() }, Split::PerRow, Writer, C::View, Sql),
        (Name::View("sv".into()), bucket(By::Group), Table, C::View, Sql),
    ];
    for (name, split, region, cache, exec) in cases {
        assert_eq!(plan(&g, &name, &ctx), Some(OpPlan { split, region, cache, exec }), "{name:?}");
    }
}

#[test]
fn rows_written_in_a_loop_use_block_positions() {
    let (g, reads) = looped();
    let [comp] = &components(&g, &reads)[..] else { panic!() };
    let w = Name::Writer { table: "w".into(), source: "a".into() };
    let names = [Name::Rows("a".into()), Name::Rows("b".into()), w, Name::View("v".into())];
    assert!(names.iter().all(|m| comp.contains(m)) && !comp.contains(&Name::Rows("c".into())));
    let ctx = Context { loops: vec![comp.clone()], ..Context::default() };
    for m in comp {
        let want = if let Name::Column { .. } = m { Region::Cell } else { Region::Range };
        assert_eq!(plan(&g, m, &ctx).map(|p| (p.region, p.cache)), Some((want, Cache::Loop)), "{m:?}");
    }
    let mut sel = Selection { run: [Name::Rows("b".into())].into(), read: [Name::Rows("a".into())].into() };
    include(&mut sel, std::slice::from_ref(comp));
    assert!(comp.iter().all(|m| sel.run.contains(m)) && sel.read.is_empty(), "selecting a member runs all");
}

#[test]
fn loop_internal_reads_never_invalidate() {
    let (g, reads) = looped();
    let inputs = inputs(&g, &components(&g, &reads)[0], &reads);
    assert_eq!(inputs, ["x", "z"].map(String::from), "member tables a, b and w are not inputs");
    let changed = [("b".to_string(), Pos(vec![3])), ("w".into(), Pos(vec![1])), ("z".into(), Pos(vec![2]))];
    assert_eq!(changes(&inputs, &changed), [Change { producer: 1, at: Pos(vec![2]), deleted: false }]);
}

#[test]
fn loop_key_covers_members_and_external_inputs() {
    let (g, reads) = looped();
    let comp = components(&g, &reads).remove(0);
    let base = loop_key(&g, &comp, &[Key([5; 16])]);
    let (mut changed, mut slower) = (g.clone(), g.clone());
    changed.view("v", "SELECT 1 FROM w");
    let Some(Node::Rows { op, .. }) = slower.nodes.get_mut(&Name::Rows("a".into())) else { panic!() };
    op.exec.concurrency = 8;
    assert_ne!(loop_key(&changed, &comp, &[Key([5; 16])]), base, "a member changed");
    assert_ne!(loop_key(&g, &comp, &[Key([6; 16])]), base, "an external input changed");
    assert_eq!(loop_key(&slower, &comp, &[Key([5; 16])]), base, "placement never enters");
}

#[test]
fn group_restarts_after_the_last_group_link() {
    let (a, b, c) = (Key([1; 16]), Key([2; 16]), Key([3; 16]));
    let closed = group_links(&[vec![a, b, c], vec![a, b]]);
    assert_eq!(closed.len(), 2, "link 2 waits for rank 1");
    assert_ne!(group_links(&[vec![a], vec![b]]), group_links(&[vec![b], vec![a]]), "rank order counts");
    let voids = group_voids(&[7, 8], closed.len() as u64);
    assert_eq!(voids, [PosRange::after(Pos(vec![7]), 1), PosRange::after(Pos(vec![8]), 1)]);
}

#[test]
fn bucket_of_is_hash_mod_p_per_row() {
    let keys: Vec<Key> = (0..64u8).map(|i| crate::keys::id_hash(&i.to_string())).collect();
    let first8 = |k: &Key| u64::from_le_bytes(k.0[..8].try_into().unwrap());
    assert!(keys.iter().all(|k| u64::from(bucket_of(k, 7)) == first8(k) % 7));
}

#[test]
fn by_positions_come_from_the_last_input_read() {
    let mut y = Yields::new(bucket(Some(&Pos(vec![4, 1])), 2));
    assert_eq!(y.take(2), [Pos(vec![4, 1, 2, 0]), Pos(vec![4, 1, 2, 1])]);
    assert_eq!(Yields::new(bucket(None, 2)).take(1), [Pos(vec![i64::MIN, 2, 0])], "before the first read");
}

#[test]
fn an_unnamed_op_output_is_written_into_its_writers_table() {
    let mut g = GraphSpec::default();
    rows(&mut g, "_kids", Some("t"), None, &[]);
    rows(&mut g, "named", Some("t"), None, &[]);
    g.write("o", "_kids");
    g.write("p", "named");
    let Some(Node::Writer { rank, .. }) =
        g.nodes.get_mut(&Name::Writer { table: "o".into(), source: "_kids".into() })
    else {
        panic!()
    };
    *rank = Some(3);
    assert_eq!(writer_of(&g, &Name::Rows("_kids".into())), Some(("o", Some(3))));
    assert_eq!(output_table(&g, &Name::Rows("_kids".into())), Some("o"), "its lease writes o");
    assert_eq!(output_table(&g, &Name::Rows("named".into())), Some("named"), "a named table is copied");
    assert_eq!(writer_of(&g, &Name::Rows("named".into())), None);
}
