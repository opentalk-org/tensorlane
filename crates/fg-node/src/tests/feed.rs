use super::*;
use crate::calls::{Split, calls, start};
use crate::cell::Cell;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_model::ids::{GenId, JobId};
use fg_model::record::ChainKind;
use fg_model::wire::{Mark, Work};
use fg_store::catalog::Catalog;
use std::sync::Arc;

fn rows(ids: &[&str], pos: &[i64]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| Pos(vec![*p])).collect::<Vec<_>>()));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(pos_values(pos.as_ref())));
    RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("x", x.clone()), ("unread", x)]).unwrap()
}

fn pos_values(pos: &dyn arrow_array::Array) -> Vec<i64> {
    Pos::from_arrow(pos.as_list::<i32>()).unwrap().into_iter().map(|p| p.0[0]).collect()
}

#[tokio::test]
async fn feed_reads_committed_then_live_dropping_at_or_below_cursor() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("t").await.unwrap();
    let f =
        fg_store::tables::write_fragment(&store, t, FileId(16), &rows(&["a", "b"], &[1, 2])).await.unwrap();
    let change = fg_store::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
    fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
    let v = catalog.head(t).await.unwrap().unwrap();
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let ir = LeaseIr { graph: GraphSpec::default(), run: vec![], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), t, Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![("t".into(), t, Some(v))];
    lease.state.files = catalog.files(t, v).await.unwrap();
    let column = crate::engine::tests::column(Stage::new("y", op, vec!["x".into()]), vec![], store.clone());
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Cell::new(t, vec![column], None))];
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store.clone(), &lease, &drivers, (input, false, None)).unwrap();
    // Live rows at positions 2 (read already, committed) and 3 race the committed read.
    live.send((GenId(5), Msg::Rows { batch: rows(&["b", "c"], &[2, 3]), file: FileId(17) })).await.unwrap();
    live.send((GenId(5), Msg::Mark(Mark::End))).await.unwrap();
    drop(live);
    let (mut seen, mut marks) = (vec![], vec![]);
    while let Some(ev) = events.recv().await {
        let ev = ev.unwrap();
        assert_eq!(ev.table, t);
        match ev.msg {
            Msg::Rows { batch, file } => {
                assert!(batch.column_by_name(crate::cell::ADDR).is_some() || file == FileId(17));
                assert!(batch.column_by_name("unread").is_none(), "only the columns the drivers read");
                seen.extend(
                    pos_values(batch.column_by_name("_pos").unwrap().as_ref())
                        .into_iter()
                        .map(|p| (p, file.0)),
                );
            }
            msg => marks.push(msg),
        }
    }
    assert_eq!(seen, [(1, 16), (2, 16), (3, 17)], "no position is read twice across the switch");
    let advanced = |p| Msg::Mark(Mark::Advanced(Pos(vec![p])));
    assert_eq!(marks, [advanced(2), advanced(3), Msg::Mark(Mark::End)], "a Cell lease passes positions on");
    let spec = InputSpec { table: t, ordered: true, columns: vec!["x".into()] };
    assert!(
        listed(&spec).is_some_and(|c| c.contains("__fg_h")),
        "chains hash the row stamps of listed reads"
    );
    let pass: Vec<Msg> = Rescan::new(store, Arc::new(lease), &spec, true).pass().try_collect().await.unwrap();
    assert!(matches!(&pass[..], [Msg::Rows { .. }, Msg::Mark(Mark::End)]), "a second pass from the start");
}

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
        stages(lease, &ir).unwrap().iter().map(|s| crate::stamp::covered(s).len()).collect::<Vec<_>>()
    };
    let (y, z) = (cover("y", keys[0], "f1"), cover("z", keys[1], "f1,c5"));
    assert_eq!(covered(vec![y.clone(), z.clone()], &mut lease), [1, 1], "both read what is current");
    assert_eq!(covered(vec![z.clone()], &mut lease), [0, 0], "y reruns, so z is open too");
    let stale = cover("z", keys[1], "f1,c4");
    assert_eq!(covered(vec![y, stale], &mut lease), [1, 0], "z read a run of y that is no longer shown");
}

#[test]
fn chain_calls_key_by_their_streams_and_constants() {
    let (op, constants) = (OpSpec::new("train", Key([3; 16]), "t", "train"), Key([4; 16]));
    let params: std::collections::BTreeMap<_, _> =
        [("rows".to_owned(), Param::Stream { table: "t".into(), column: None, fields: vec![] })].into();
    let (value, rows) = (Name::Value("model".into()), Name::Rows("out".into()));
    let mut g = GraphSpec::default();
    g.nodes.insert(value.clone(), Node::Value { op: op.clone(), params: params.clone(), constants });
    let id_field = String::new();
    g.nodes.insert(rows.clone(), Node::Rows { op, params, constants, over: None, id_field, by: None });
    let mut ir = LeaseIr { graph: g, run: vec![value], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(9), Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![("t".into(), TableId(1), Some(5))];
    let [(spec, key, Split::One, _)] = &calls(&lease, &ir).unwrap()[..] else { panic!("one Range call") };
    let streams: Vec<_> = spec.streams.iter().map(|s| (s.param.as_str(), s.id)).collect();
    assert_eq!((streams, spec.kind, spec.read_version), (vec![("rows", TableId(1))], ChainKind::Stream, 5));
    let stream_key = fg_logic::keys::stream_key(TableId(1), None);
    let call = fg_logic::keys::cell_key(&Key([3; 16]), &[4; 16], &[stream_key]);
    assert_eq!(*key, call);
    let stored =
        fg_model::wire::ChainStart { call_key: call, block: 7, from: 3, links: vec![], state_at: vec![] };
    (lease.state.chains, lease.blocks) = (vec![stored], 1..2);
    assert_eq!(
        (start(&lease, call).block, start(&lease, Key([1; 16])).block),
        (7, 1),
        "a stored start, else fresh"
    );
    // `count=2`, the op's worker count: the lease of a stream call runs its region's rank.
    let ops = vec![fg_model::rpc::Listing { op: "train".into(), graph: None }];
    let (name, memory, hosts, env) = (String::new(), String::new(), vec![], None);
    let w = fg_model::rpc::WorkerDef { name, ops, env, cpu: 1.0, gpu: 0.0, memory, count: 2, hosts };
    (lease.env.workers, lease.region.rank, ir.run) = (vec![w], Some((1, 2)), vec![rows]);
    let [(spec, key, Split::Rank(1, 2), _)] = &calls(&lease, &ir).unwrap()[..] else { panic!("rank 1 of 2") };
    let group = fg_logic::keys::group_key(&call, 2);
    assert_eq!((*key, spec.kind), (fg_logic::keys::bucket_key(&group, 1), ChainKind::Group));
}

#[tokio::test]
async fn ordered_reads_merge_fragments_by_position() {
    // Fragment 17 holds rows re-inserted at old positions (an update) between those of 16.
    let frag =
        |f: u64, pos: &[i64]| futures::stream::iter([Ok((FileId(f), rows(&vec!["r"; pos.len()], pos)))]);
    let read = merge::by_pos(vec![frag(16, &[1, 2, 4, 6]).boxed(), frag(17, &[3, 5]).boxed()]);
    let read: Vec<(FileId, RecordBatch)> = read.try_collect().await.unwrap();
    let seen: Vec<_> =
        read.iter().flat_map(|(f, b)| pos_values(b["_pos"].as_ref()).into_iter().map(|p| (p, f.0))).collect();
    assert_eq!(seen, [(1, 16), (2, 16), (3, 17), (4, 16), (5, 17), (6, 16)]);
    assert_eq!(read.len(), 5, "runs below the other fragment's next position go as one slice");
}

/// The positions of the next events of a live merge, up to a quiet `ms`, and whether it ended.
async fn released(events: &mut mpsc::Receiver<Result<Event>>, ms: u64) -> (Vec<i64>, bool) {
    let mut seen = vec![];
    while let Ok(ev) = tokio::time::timeout(std::time::Duration::from_millis(ms), events.recv()).await {
        match ev.expect("the merge never stops before its writers end").unwrap().msg {
            Msg::Rows { batch, .. } => seen.extend(pos_values(batch["_pos"].as_ref())),
            Msg::Mark(Mark::End) => return (seen, true),
            _ => {}
        }
    }
    (seen, false)
}

#[tokio::test]
async fn live_rows_of_several_writers_merge_by_pos_and_end_after_every_writer() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = merge::Live { rx, writers: vec![GenId(1), GenId(2)], ordered: true, marks: true };
    tokio::spawn(merge::follow(TableId(1), None, live, out, None, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send((GenId(1), batch(&[1, 3]))).await.unwrap();
    tx.send((GenId(2), batch(&[2, 4]))).await.unwrap();
    assert_eq!(
        released(&mut events, 100).await,
        (vec![1, 2, 3], false),
        "4 waits: writer 1 may still send it"
    );
    tx.send((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![5]))))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![4], false), "writer 1 sends nothing below 5");
    tx.send((GenId(1), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 2 has not ended");
    tx.send((GenId(2), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true), "every writer ended");
}

#[tokio::test]
async fn an_arrival_order_input_ends_after_every_writer() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = merge::Live { rx, writers: vec![GenId(1)], ordered: false, marks: false };
    tokio::spawn(merge::follow(TableId(1), None, live, out, None, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send((GenId(1), batch(&[5]))).await.unwrap();
    // A writer the lease did not list joins on its first message.
    tx.send((GenId(3), batch(&[1]))).await.unwrap();
    tx.send((GenId(1), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![5, 1], false), "arrival order; writer 3 is open");
    tx.send((GenId(3), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true));
}

#[tokio::test]
async fn a_live_edge_waits_for_announced_writers_and_ends_opened_ones_by_their_own_end() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = merge::Live { rx, writers: vec![GenId(1)], ordered: true, marks: false };
    tokio::spawn(merge::follow(TableId(1), None, live, out, None, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    let push = |w: u64| Msg::Push(fg_model::wire::Push { table: TableId(1), writer: GenId(w) });
    let ended = |w: u64| {
        Msg::Ended(fg_model::wire::Ended {
            generation: GenId(w),
            last: vec![],
            outcome: fg_model::wire::Outcome::Done,
        })
    };
    // Writer 3 was granted after this lease: the coordinator announces it (the node sends Advanced([])).
    tx.send((GenId(3), Msg::Mark(Mark::Advanced(Pos(vec![]))))).await.unwrap();
    tx.send((GenId(1), push(1))).await.unwrap();
    tx.send((GenId(1), batch(&[1]))).await.unwrap();
    // The coordinator's end of writer 1 overtakes its edge: an opened edge ends by its own End.
    tx.send((GenId(1), ended(1))).await.unwrap();
    tx.send((GenId(1), batch(&[2]))).await.unwrap();
    tx.send((GenId(1), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 3 may still send below 1");
    // Writer 3's edge never opened here: the coordinator's end ends it.
    tx.send((GenId(3), ended(3))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}
