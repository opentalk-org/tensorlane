use super::*;
use crate::calls::{Split, calls, start};
use crate::cell::Cell;
use crate::stages::Stage;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_logic::ir::{LeaseIr, Name, Node, Param};
use fg_model::ids::Key;
use fg_model::ids::{GenId, JobId};
use fg_model::record::ChainKind;
use fg_model::wire::{Mark, Work};
use fg_store::catalog::Catalog;
use std::sync::Arc;

fn rows(ids: &[&str], pos: &[i64]) -> RecordBatch {
    with_x(ids, pos, pos.iter().map(|p| Some(*p)).collect())
}

/// Rows with `x` given (NULL: no cell yet).
fn with_x(ids: &[&str], pos: &[i64], x: Vec<Option<i64>>) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| Pos(vec![*p])).collect::<Vec<_>>()));
    let x: ArrayRef = Arc::new(Int64Array::from(x));
    RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("x", x.clone()), ("unread", x)]).unwrap()
}

/// Tables `names`, each committed as rows a, b at positions 1, 2 (`x` NULL at 2), and a lease
/// reading them live, the `i`th written by writer `5 + i`.
async fn committed(names: &[&str]) -> (fg_testkit::TempStore, Store, Lease) {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let ir = LeaseIr { graph: GraphSpec::default(), run: vec![], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(99), Work::Graph(ir.encode()), 1..9);
    for (i, name) in names.iter().enumerate() {
        let t = catalog.create_table(name).await.unwrap();
        let committed = with_x(&["a", "b"], &[1, 2], vec![Some(1), None]);
        let f = fg_store::tables::write_fragment(&store, t, FileId(16 + i as u64 * 10), &committed)
            .await
            .unwrap();
        let change = fg_store::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
        fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
        let v = catalog.head(t).await.unwrap().unwrap();
        lease.heads.push((name.to_string(), t, Some(v)));
        lease.state.files.extend(catalog.files(t, v).await.unwrap());
        let producers = vec![(GenId(5 + i as u64), String::new())];
        lease.inputs.push(fg_model::lease::LiveInput { table: t, ordered: true, producers });
    }
    lease.table = lease.inputs[0].table;
    (s, store, lease)
}

/// A Cell lease over `committed(["t"])`, whose live edge writer 5 writes.
async fn cell_feed() -> (fg_testkit::TempStore, Store, Lease, Vec<Box<dyn Driver>>) {
    let (s, store, lease) = committed(&["t"]).await;
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let column = crate::engine::tests::column(Stage::new("y", op, vec!["x".into()]), vec![], store.clone());
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Cell::new(lease.table, vec![column], None))];
    (s, store, lease, drivers)
}

fn pos_values(pos: &dyn arrow_array::Array) -> Vec<i64> {
    Pos::from_arrow(pos.as_list::<i32>()).unwrap().into_iter().map(|p| p.0[0]).collect()
}

#[tokio::test]
async fn feed_reads_committed_then_live_overlaying_cells_at_or_below_cursor() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let t = lease.table;
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store.clone(), &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // Writer 5 sends the cell of 2 (read already, x NULL: it waits for it) and the new row 3.
    let cells = with_x(&["b", "c"], &[2, 3], vec![Some(20), Some(3)]);
    live.send((GenId(5), Some(lease.table), Msg::Rows { batch: cells, file: FileId(17) })).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End))).await.unwrap();
    drop(live);
    let (mut seen, mut marks) = (vec![], vec![]);
    while let Some(ev) = events.recv().await {
        let ev = ev.unwrap();
        assert_eq!(ev.table, t);
        match ev.msg {
            Msg::Rows { batch, file } => {
                assert!(batch.column_by_name(crate::cell::ADDR).is_some() || file == FileId(17));
                assert!(batch.column_by_name("unread").is_none(), "only the columns the drivers read");
                let x = batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter();
                let pos = pos_values(batch.column_by_name("_pos").unwrap().as_ref()).into_iter();
                seen.extend(pos.zip(x).map(|(p, x)| (p, x, file.0)));
            }
            msg => marks.push(msg),
        }
    }
    let want = [(1, Some(1), 16), (2, Some(20), 16), (3, Some(3), 17)];
    assert_eq!(seen, want, "a row read already takes its live cells; no position is read twice");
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
    let live = live::Live { rx, writers: vec![GenId(1), GenId(2)], ordered: true, marks: true };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send(Ok((GenId(1), batch(&[1, 3])))).await.unwrap();
    tx.send(Ok((GenId(2), batch(&[2, 4])))).await.unwrap();
    assert_eq!(
        released(&mut events, 100).await,
        (vec![1, 2, 3], false),
        "4 waits: writer 1 may still send it"
    );
    tx.send(Ok((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![5])))))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![4], false), "writer 1 sends nothing below 5");
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 2 has not ended");
    tx.send(Ok((GenId(2), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true), "every writer ended");
}

#[tokio::test]
async fn an_arrival_order_input_ends_after_every_writer() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: false, marks: false };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    tx.send(Ok((GenId(1), batch(&[5])))).await.unwrap();
    // A writer the lease did not list joins on its first message.
    tx.send(Ok((GenId(3), batch(&[1])))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![5, 1], false), "arrival order; writer 3 is open");
    tx.send(Ok((GenId(3), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![], true));
}

#[tokio::test]
async fn a_live_edge_waits_for_announced_writers_and_ends_opened_ones_by_their_own_end() {
    let ((tx, rx), (out, mut events)) = (mpsc::channel(16), mpsc::channel(16));
    let live = live::Live { rx, writers: vec![GenId(1)], ordered: true, marks: false };
    let edge = live::Edge::new(live, None, false);
    tokio::spawn(merge::follow(vec![(TableId(1), None, edge)], out, None));
    let batch = |p: &[i64]| Msg::Rows { batch: rows(&vec!["r"; p.len()], p), file: FileId(9) };
    let push = |w: u64| Msg::Push(fg_model::wire::Push { table: TableId(1), writer: GenId(w) });
    let ended = |w: u64| {
        Msg::Ended(fg_model::wire::Ended {
            generation: GenId(w),
            last: vec![],
            outcome: fg_model::wire::Outcome::Done,
        })
    };
    // Writer 3 was granted after this lease: the coordinator announces it. Writer 1's edge opens.
    tx.send(Ok((GenId(3), push(3)))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::Advanced(Pos(vec![])))))).await.unwrap();
    tx.send(Ok((GenId(1), batch(&[1])))).await.unwrap();
    // The coordinator's end of writer 1 overtakes its edge: an opened edge ends by its own End.
    tx.send(Ok((GenId(1), ended(1)))).await.unwrap();
    tx.send(Ok((GenId(1), batch(&[2])))).await.unwrap();
    tx.send(Ok((GenId(1), Msg::Mark(Mark::End)))).await.unwrap();
    assert_eq!(released(&mut events, 100).await, (vec![], false), "writer 3 may still send below 1");
    // Writer 3's edge never opened here: the coordinator's end ends it.
    tx.send(Ok((GenId(3), ended(3)))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_read_row_waits_until_its_writers_pass_it() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    assert_eq!(released(&mut events, 200).await, (vec![], false), "writer 5 may still send a cell of 1 or 2");
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::Advanced(Pos(vec![1]))))).await.unwrap();
    live.send((
        GenId(5),
        Some(lease.table),
        Msg::Rows { batch: with_x(&["b"], &[2], vec![None]), file: FileId(17) },
    ))
    .await
    .unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End))).await.unwrap();
    // A NULL a writer sends (a failed call) leaves the read value; the batch goes whole.
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_read_row_waits_for_a_writer_granted_after_the_reader() {
    let (_s, store, mut lease, drivers) = cell_feed().await;
    lease.inputs[0].producers.clear(); // the reader was granted first: its writer comes by `Push`
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    assert_eq!(released(&mut events, 200).await, (vec![], false), "a live edge has a writer to come");
    let push = fg_model::wire::Push { table: lease.table, writer: GenId(5) };
    live.send((GenId(5), Some(lease.table), Msg::Push(push))).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End))).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_live_input_never_holds_its_writers_back_and_spills_past_its_credit() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, rx) = mpsc::channel(1);
    let (a, b) = (TableId(1), TableId(2));
    let mut outs = crate::feed::inbox::spool(rx, &[a, b], dir.path(), 1024);
    let batch = |p: i64| Msg::Rows { batch: rows(&["r"], &[p]), file: FileId(9) };
    // Nobody reads yet: 200 rows of a still go in at once, past the 1 KiB credit.
    let sent = async {
        for p in 0..200 {
            tx.send((GenId(5), Some(a), batch(p))).await.unwrap();
        }
        tx.send((GenId(5), None, Msg::Mark(Mark::End))).await.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), sent)
        .await
        .expect("the writer is never held back");
    assert!(dir.path().join("live-1.spill").exists(), "past the credit, rows spill");
    drop(tx);
    let mut seen = vec![];
    let mut a_rx = outs.remove(&a).unwrap();
    while let Some(m) = a_rx.recv().await {
        match m.unwrap() {
            (GenId(5), Msg::Rows { batch, .. }) => seen.extend(pos_values(batch["_pos"].as_ref())),
            (_, msg) => assert_eq!(msg, Msg::Mark(Mark::End)),
        }
    }
    assert_eq!(seen, (0..200).collect::<Vec<_>>(), "in order, from memory then the spill");
    let b_rx = &mut outs.get_mut(&b).unwrap();
    assert!(
        matches!(b_rx.recv().await, Some(Ok((GenId(5), Msg::Mark(Mark::End))))),
        "an Ended reaches every input"
    );
    assert!(!dir.path().join("live-1.spill").exists(), "read back whole, the spill goes");
}

#[tokio::test]
async fn a_writer_far_ahead_of_a_held_read_is_never_held_back() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let (live, input) = mpsc::channel(1);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // Nobody reads the feed: the writer's 500 new rows still go in at once.
    let sent = async {
        for p in 3..503 {
            let rows = Msg::Rows { batch: rows(&["n"], &[p]), file: FileId(17) };
            live.send((GenId(5), Some(lease.table), rows)).await.unwrap();
        }
        live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End))).await.unwrap();
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), sent)
        .await
        .expect("the writer is never held back");
    let (seen, ended) = released(&mut events, 2000).await;
    assert_eq!((seen, ended), ((1..503).collect(), true), "the held rows, then every live row, in order");
}

/// Reads `tables` in `_pos` order, as a join view does; the feed is read without it.
struct Joined(Vec<TableId>);

impl Driver for Joined {
    fn inputs(&self) -> Vec<InputSpec> {
        self.0.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn event<'a>(
        &'a mut self,
        _: Event,
        _: &'a mut crate::engine::Sink,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
    fn round<'a>(&'a mut self, _: &'a mut crate::engine::Sink) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
    fn finish<'a>(
        &'a mut self,
        _: &'a mut crate::engine::Sink,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
}

#[tokio::test]
async fn every_live_side_of_a_join_waits_for_its_cells() {
    let (_s, store, lease) = committed(&["t", "s"]).await;
    let (t, s) = (lease.inputs[0].table, lease.inputs[1].table);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Joined(vec![t, s]))];
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    let cell = |x| Msg::Rows { batch: with_x(&["b"], &[2], vec![Some(x)]), file: FileId(40) };
    live.send((GenId(6), Some(s), cell(200))).await.unwrap();
    live.send((GenId(6), Some(s), Msg::Mark(Mark::End))).await.unwrap();
    live.send((GenId(5), Some(t), cell(100))).await.unwrap();
    live.send((GenId(5), Some(t), Msg::Mark(Mark::End))).await.unwrap();
    let (mut seen, mut ends) = (vec![], 0);
    while ends < 2 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match ev.msg {
            Msg::Rows { batch, .. } => {
                let x = batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter();
                seen.extend(x.map(|x| (ev.table, x)));
            }
            Msg::Mark(Mark::End) => ends += 1,
            _ => {}
        }
    }
    let want = [(t, Some(1)), (t, Some(100)), (s, Some(1)), (s, Some(200))];
    assert_eq!(seen, want, "each side's read row takes the cell its own writer sends");
}

#[tokio::test]
async fn a_read_row_takes_a_cell_its_writer_found_in_a_cache_run() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let mut w = fg_store::cellrun_io::CellWriter::new("y", Key([3; 16]));
    w.push(FileId(4), &[0], &[Key([4; 16])], &[], Arc::new(Int64Array::from(vec![42]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = fg_store::cellrun_io::write(&store, TableId(1), FileId(40), &run).await.unwrap();
    let run = crate::engine::tests::cache(f.tail.clone(), run.op_key);
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // The writer sends no row for 2: its cell was a hit, named by the notice.
    let hits = fg_model::wire::Hits { column: "x".into(), run, rows: vec![(Pos(vec![2]), 0)] };
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::Hits(hits)))).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End))).await.unwrap();
    let mut seen = vec![];
    loop {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv()).await.unwrap();
        match ev.unwrap().unwrap().msg {
            Msg::Rows { batch, .. } => {
                seen.extend(batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter());
            }
            Msg::Mark(Mark::End) => break,
            Msg::Mark(Mark::Hits(_)) => panic!("a notice of hits goes no further than the feed"),
            _ => {}
        }
    }
    assert_eq!(seen, [Some(1), Some(42)], "the hit's value, read from its run");
}
