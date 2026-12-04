use super::*;
use fg_logic::ir::GraphSpec;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::wire::Work;

#[test]
fn stages_follow_what_they_read() {
    let op = |n: &str| OpSpec::new(n, Key([n.as_bytes()[0]; 16]), "t", n);
    let mut g = GraphSpec::default();
    g.column("t", "z", &op("g"), &["y"]);
    g.column("t", "y", &op("f"), &["x"]);
    let run = vec![
        Name::Column { table: "t".into(), column: "z".into() },
        Name::Column { table: "t".into(), column: "y".into() },
    ];
    let ir = LeaseIr { graph: g, run, read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    lease.state.keeps = vec![(op("f").op_key, vec![Key([9; 16])])];
    let stages = stages(&lease, &ir).unwrap();
    let names: Vec<&str> = stages.iter().map(|s| s.column.as_str()).collect();
    assert_eq!(names, ["y", "z"], "z reads y");
    assert_eq!(stages[0].keys, [op("f").op_key, Key([9; 16])], "kept keys are accepted");
}

#[test]
fn a_stage_is_covered_only_while_what_it_read_is_current() {
    use fg_model::record::{Args, Coverage, File, Recipe, Time};
    let op = |n: &str| OpSpec::new(n, Key([n.as_bytes()[0]; 16]), "t", n);
    let mut g = GraphSpec::default();
    g.column("t", "z", &op("g"), &["y"]);
    g.column("t", "y", &op("f"), &["x"]);
    let run = ["y", "z"].map(|c| Name::Column { table: "t".into(), column: c.into() }).to_vec();
    let ir = LeaseIr { graph: g, run, read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    let recipe = |c: &str, o: &str, args: &[&str]| Recipe {
        table_id: TableId(1),
        column_name: c.into(),
        op_key: op(o).op_key,
        job: None,
        defined: Time(0),
        args: Args(args.iter().map(|a| a.to_string()).collect()),
        recipe: Key([0; 16]),
        removed: None,
    };
    lease.state.recipes = vec![recipe("y", "f", &["x"]), recipe("z", "g", &["y"])];
    let file = |id: u64, column: Option<&str>, o: &str| File {
        table_id: TableId(1),
        id: FileId(id),
        fragment: FileId(1),
        column_name: column.map(String::from),
        op_key: column.map(|_| op(o).op_key),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: 0,
        tail_end: 0,
        size: 0,
        retired: None,
        extra: String::new(),
        span: String::new(),
    };
    lease.state.files = vec![file(1, None, ""), file(5, Some("y"), "f"), file(6, Some("z"), "g")];
    let keys: Vec<Key> = stages(&lease, &ir).unwrap().iter().map(|s| s.recipe()).collect();
    let cover = |c: &str, recipe: Key, files_read: &str| Coverage {
        table_id: TableId(1),
        fragment: FileId(1),
        column_name: c.into(),
        op_key: op(if c == "y" { "f" } else { "g" }).op_key,
        files_read: files_read.into(),
        sample: None,
        recipe,
    };
    let covered = |coverage: Vec<Coverage>, lease: &mut Lease| {
        lease.state.coverage = coverage;
        stages(lease, &ir).unwrap().iter().map(|s| crate::stages::covered(s).len()).collect::<Vec<_>>()
    };
    let (y, z) = (cover("y", keys[0], "f1"), cover("z", keys[1], "f1,c5"));
    assert_eq!(covered(vec![y.clone(), z.clone()], &mut lease), [1, 1], "both read what is current");
    assert_eq!(covered(vec![z.clone()], &mut lease), [0, 0], "y reruns, so z is open too");
    let stale = cover("z", keys[1], "f1,c4");
    assert_eq!(covered(vec![y, stale], &mut lease), [1, 0], "z read a run of y that is no longer shown");
}

#[test]
fn a_stage_reading_a_stream_keys_its_cells_and_coverage_on_its_version() {
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let mut g = GraphSpec::default();
    g.column("t", "y", &op, &["x"]);
    let name = Name::Column { table: "t".into(), column: "y".into() };
    let Some(Node::Column { params, .. }) = g.nodes.get_mut(&name) else { panic!() };
    params.insert("s".into(), Param::Stream { table: "u".into(), column: Some("v".into()), fields: vec![] });
    let ir = LeaseIr { graph: g, run: vec![name], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    assert!(stages(&lease, &ir).is_err(), "a stream the lease has no head of");
    let at = |lease: &mut Lease, v| {
        lease.heads = vec![("u".into(), TableId(2), Some(v))];
        stages(lease, &ir).unwrap().remove(0)
    };
    let (v3, v4) = (at(&mut lease, 3), at(&mut lease, 4));
    assert_eq!(v3.streams, [keys::stream_key_at(TableId(2), Some("v"), 3)]);
    assert_ne!(v3.streams, v4.streams, "a change of the stream changes every cell key");
    assert_ne!(v3.recipe(), v4.recipe(), "and the recipe its coverage holds");
}

#[test]
fn named_rows_writer_in_loop_lease_is_not_skipped() {
    let op = OpSpec::new("train", Key([8; 16]), "python", "m:train");
    let mut g = GraphSpec::default();
    let rows = Name::Rows("policy_raw".into());
    g.nodes.insert(
        rows.clone(),
        Node::Rows {
            op: op.clone(),
            params: Default::default(),
            constants: Key::default(),
            over: None,
            id_field: "id".into(),
            by: None,
        },
    );
    let w_named = Name::Writer { table: "_pu".into(), source: "policy_raw".into() };
    g.nodes.insert(w_named.clone(), Node::Writer { column: None, rank: Some(0) });
    let anon = Name::Rows("_anon".into());
    g.nodes.insert(
        anon.clone(),
        Node::Rows {
            op,
            params: Default::default(),
            constants: Key::default(),
            over: None,
            id_field: "id".into(),
            by: None,
        },
    );
    let w_anon = Name::Writer { table: "dst".into(), source: "_anon".into() };
    g.nodes.insert(w_anon.clone(), Node::Writer { column: None, rank: Some(0) });
    let ir = LeaseIr { graph: g, run: vec![rows, w_named, anon, w_anon], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![
        ("policy_raw".into(), TableId(1), None),
        ("_pu".into(), TableId(2), None),
        ("_anon".into(), TableId(3), None),
        ("dst".into(), TableId(4), None),
    ];
    let ws = crate::writer::writers(&lease, &ir).unwrap();
    assert_eq!(ws.len(), 1, "named source writer runs in loop; unnamed _anon writer is still skipped");
}
