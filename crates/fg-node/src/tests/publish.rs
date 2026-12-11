use super::*;
use crate::engine::tests::{DEADLINE, double, start, store, worker};
use crate::engine::{Driver, Event, InputSpec, Sink, drive};
use crate::storage::CellWriter;
use crate::upload::Window;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, StringArray};
use fg_link::{Carrier, Faults, Link, pair};
use fg_model::ids::{GenId, Key, TableId, ids_schema};
use fg_model::wire::Msg;
use fg_model::wire::{DataFile, ErrorKind, Landed, Refused};
use futures::future::BoxFuture;
use std::time::Duration;

/// A publisher of table 3 under gen 1; the coordinator's and the node's ends of its link.
async fn publisher() -> (Publisher, Link, Link) {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..9);
    (Publisher::new(GenId(1), TableId(3), node.open("publish").await.unwrap(), outbox), coordinator, node)
}

/// The run of `x * 10` for the offsets of fragment 5, pushed in batches cut at `cuts`.
fn run(offsets: &[u32], cuts: &[usize]) -> CellRun {
    let mut w = CellWriter::new("y", Key([1; 16]));
    for part in offsets.chunk_by(|a, _| !cuts.contains(&(*a as usize + 1))) {
        let values: ArrayRef = Arc::new(Int64Array::from_iter_values(part.iter().map(|&o| o as i64 * 10)));
        let keys: Vec<Key> = part.iter().map(|&o| Key([o as u8; 16])).collect();
        assert!(w.push(FileId(5), part, &keys, &[], values).unwrap().is_none());
    }
    w.round().unwrap().pop().unwrap()
}

async fn next(s: &Stream) -> Part {
    let got = tokio::time::timeout(std::time::Duration::from_secs(5), s.recv()).await.expect("no part");
    let Ok(Some(Msg::Part(part))) = got else { panic!("a part") };
    *part
}

#[tokio::test]
async fn parts_carry_refs_voids_records_and_open_deps() {
    let (mut p, coordinator, _node) = publisher().await;
    let ((), ()) = (p.read(&[FileId(2), FileId(4)]), p.notice(&[FileId(2)]));
    let hit = Ref { table: TableId(1), file: FileId(40), row: 0, edge: None };
    p.write(&store(), run(&[0, 1, 2], &[]), &[(1, hit)], (Key([2; 16]), false)).await.unwrap();
    p.void(FileId(5), vec![7]);
    let names = ["_id", "column", "error_type", "message", "traceback"];
    let error = |c: &str| -> ArrayRef { Arc::new(StringArray::from(vec![c])) };
    let errors = RecordBatch::try_from_iter(names.map(|n| (n, error(n)))).unwrap();
    p.errors_to = Some((crate::storage::ERRORS, fg_model::ids::JobId(7), TableId(9), (4, 0)));
    p.fail(errors.clone());
    p.write_errors(&store()).await.unwrap();
    assert_eq!(p.publish(Round::Interval).await.unwrap(), 1);
    let part = next(&coordinator.accept().await.unwrap()).await;
    assert_eq!((part.generation, part.table, part.seq), (GenId(1), TableId(3), 1));
    assert_eq!(part.round, Round::Now, "a gen's first part asks for a round at once");
    let [c] = &part.cells[..] else { panic!("one run") };
    let ty = fg_store::schema::field_of("y", Some(&c.value_type)).unwrap();
    assert_eq!(
        (c.id, c.fragment, c.rows, ty.data_type()),
        (FileId(1), FileId(5), 3, &arrow_schema::DataType::Int64)
    );
    assert_eq!((c.refs, c.recipe, &c.reads[..]), (1, Key([2; 16]), &[FileId(5)][..]));
    assert_eq!(part.voids, [(FileId(5), vec![7])]);
    assert_eq!(part.errors.iter().map(|f| (f.id, f.rows)).collect::<Vec<_>>(), [(FileId(2), 1)], "fg.errors");
    p.fail(errors);
    p.write_errors(&store()).await.unwrap();
    assert_eq!(p.errors_to.unwrap().3, (4, 2), "the next failure records take the next positions");
    assert_eq!(part.deps, [FileId(4)], "only files no notice showed committed");
    let wire = Msg::decode(Msg::Part(Box::new(part.clone())).encode().unwrap().into()).unwrap();
    assert_eq!(wire, Msg::Part(Box::new(part)));
}

#[tokio::test]
async fn records_of_the_publishers_own_table_are_its_files() {
    let (mut p, coordinator, _node) = publisher().await; // fg.calls is table 3 here
    let op = fg_logic::ir::OpSpec::new("f", Key([7; 16]), "python", "m:f");
    let call = crate::records::CallRecord {
        key: Key([1; 16]),
        attempt: 1,
        rows: (2, 2),
        at: (1, 2),
        ok: true,
        stats: None,
        cached: 0,
    };
    let args = crate::records::CallArgs::of(&[]);
    let calls = crate::records::calls(&op, &args, &[call]).unwrap().unwrap();
    p.errors_to = Some((crate::storage::CALLS, fg_model::ids::JobId(7), TableId(3), (4, 0)));
    p.fail(calls);
    p.write_errors(&store()).await.unwrap();
    p.publish(Round::Now).await.unwrap();
    let part = next(&coordinator.accept().await.unwrap()).await;
    assert_eq!(part.files.iter().map(|f| f.rows).collect::<Vec<_>>(), [1], "one fg.calls fragment");
    assert!(part.files[0].columns.iter().any(|c| c.0 == "call_key") && part.errors.is_empty());
}

#[tokio::test]
async fn new_rows_are_files_and_their_ids_go_before_the_part() {
    let (mut p, coordinator, _node) = publisher().await;
    let ((), ()) = (p.probed(7), p.index = vec!["k".into()]); // the table's `index=`
    let id: ArrayRef = Arc::new(StringArray::from(vec!["b", "b", "a"])); // b emitted twice at one `_pos`
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![1, 0]), Pos(vec![1, 0]), Pos(vec![1, 1])]));
    let k: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "x"]));
    let rows = RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("k", k)]).unwrap();
    let (f, _) = (p.rows(&store(), &rows).await.unwrap(), p.publish(Round::Interval).await.unwrap());
    let s = coordinator.accept().await.unwrap();
    let Some(Msg::Ids(ids)) = s.recv().await.unwrap() else { panic!("ids first") };
    let part = next(&s).await;
    assert_eq!((ids.seq, ids.probed, ids.body.schema().as_ref()), (1, 7, &ids_schema()));
    let hashes = ids.body.column(0).as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
    let hashes: Vec<_> = hashes.iter().map(|h| h.unwrap()).collect();
    let mut want = [fg_logic::keys::id_hash("a").0, fg_logic::keys::id_hash("b").0];
    want.sort();
    assert_eq!(hashes, want, "sorted, one per id: emit dedupe drops the second b");
    let [file] = &part.files[..] else { panic!("one fragment") };
    assert_eq!((file.id, file.rows, part.cells.len()), (f, 3, 0));
    let ix_count =
        file.extra.iter().filter(|e| matches!(e.map, fg_model::part::MapKind::Index { .. })).count();
    assert!(file.columns.iter().any(|c| c.0 == "_pos") && ix_count == 1, "{:?}", file.extra);
    let (mut p, _coordinator, _node) = publisher().await; // an `_id` at two positions fails (O6)
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![1, 0]), Pos(vec![1, 1]), Pos(vec![1, 2])]));
    let parent: ArrayRef = Arc::new(StringArray::from(vec!["p", "q", "r"]));
    let id = rows.column(0).clone();
    let rows = RecordBatch::try_from_iter([("_id", id.clone()), ("_pos", pos), ("_parent", parent)]);
    p.rows(&store(), &rows.unwrap()).await.unwrap();
    let held = p.ids.1[0].1.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    assert_eq!(held, ["_id", "_parent"], "a sealed fragment's rows go once written; its names stay");
    let values = |a: &ArrayRef| a.to_data().buffers()[1].as_ptr();
    assert_ne!(values(p.ids.1[0].1.column(0)), values(&id), "copied: they hold no batch the rows came in");
    let err = p.publish(Round::Now).await.unwrap_err().to_string();
    assert!(err.contains("_id b written twice, by parent p and by parent q"), "{err}");
}

#[tokio::test]
async fn rows_of_a_wider_type_start_the_next_part_and_narrower_rows_are_cast_up() {
    let batch = |at: i64, v: ArrayRef| {
        let (id, pos) = (StringArray::from(vec![format!("r{at}")]), Pos::to_arrow(&[Pos(vec![at])]));
        RecordBatch::try_from_iter([("_id", Arc::new(id) as ArrayRef), ("_pos", Arc::new(pos)), ("v", v)])
            .unwrap()
    };
    let (int, float): (ArrayRef, ArrayRef) =
        (Arc::new(Int64Array::from(vec![1])), Arc::new(arrow_array::Float64Array::from(vec![1.5])));
    let parts = async |p: &mut Publisher, coordinator: &Link, n: usize| {
        p.publish(Round::Interval).await.unwrap();
        let (s, mut types) = (coordinator.accept().await.unwrap(), vec![]);
        while types.len() < n {
            let soon = std::time::Duration::from_secs(5);
            let Ok(Ok(Some(msg))) = tokio::time::timeout(soon, s.recv()).await else { break };
            if let Msg::Part(part) = msg {
                let v = |f: &DataFile| f.columns.iter().find(|c| c.0 == "v").unwrap().1.contains("Float64");
                types.push(part.files.iter().map(v).collect::<Vec<bool>>());
            }
        }
        types
    };
    let (mut p, coordinator, _node) = publisher().await;
    for (at, v) in [(0, &int), (1, &float), (2, &int)] {
        p.rows(&store(), &batch(at, v.clone())).await.unwrap();
    }
    let floats = parts(&mut p, &coordinator, 2).await;
    assert_eq!(floats, [vec![false], vec![true, true]], "one type per part; the late int is cast up");
    let (mut p, coordinator, _node) = publisher().await;
    p.types.insert("v".into(), arrow_schema::DataType::Float64); // the table's stored type
    p.rows(&store(), &batch(0, int)).await.unwrap();
    assert_eq!(parts(&mut p, &coordinator, 1).await, [vec![true]], "cast up to the stored type");
}

#[tokio::test]
async fn parts_are_identified_by_gen_table_seq_only() {
    let mut parts = vec![];
    for cuts in [&[1][..], &[2]] {
        let (mut p, coordinator, _node) = publisher().await;
        p.write(&store(), run(&[0, 1, 2], cuts), &[], (Key([2; 16]), false)).await.unwrap();
        p.publish(Round::Interval).await.unwrap();
        parts.push(next(&coordinator.accept().await.unwrap()).await);
    }
    assert_eq!(parts[0], parts[1], "batch boundaries do not enter a part");
}

#[tokio::test]
async fn deps_stamp_through_unstored_stages() {
    // y is unstored; z = f(y) is stored. Rows read live from f9 reach z through y, still stamped f9.
    let ((mut y, input), f) = (crate::cell::tests::rows(&[(5, 0, 1)]), Faults::default());
    let w = || worker(&f, double);
    y.store = fg_logic::ir::Store::Unstored;
    let z = crate::cell::Stage::new("z", y.op.clone(), vec!["y".into()]);
    let (tx, _out, coordinator, _) = start(vec![(y, vec![w().await]), (z, vec![w().await])], store()).await;
    let ((), ()) = (tx.send(Msg::Rows { batch: input, file: FileId(9) }).await.unwrap(), drop(tx));
    let part = next(&coordinator.accept().await.unwrap()).await;
    assert_eq!((part.deps, part.cells.len()), (vec![FileId(9)], 1), "one run, for z");
}

#[tokio::test]
async fn a_checkpoint_publishes_before_its_put_lands() {
    let ((mut p, coordinator, _node), s) = (publisher().await, fg_testkit::TempStore::default());
    let (store, hash) = (Store::new(Arc::new(s.faults.clone()), &s.url).unwrap(), "ab".repeat(32));
    s.faults.inject(fg_testkit::Op::Put, "", fg_testkit::Action::Block);
    let pack = p.checkpoint(&store, &hash, b"state".to_vec()).await.unwrap();
    p.publish(Round::Interval).await.unwrap();
    let stream = coordinator.accept().await.unwrap();
    let part = next(&stream).await;
    assert_eq!((part.pending, part.packs[0].id), (vec![pack], pack), "named before the PUT lands");
    let ((), ()) = (s.faults.clear(""), p.land(true).await.unwrap());
    assert_eq!(stream.recv().await.unwrap(), Some(Msg::Landed(Landed { seq: 1, files: vec![pack] })));
    // A GC marked the pack: parts 1 and 2 are refused, and come again in order with a new pack.
    p.publish(Round::Interval).await.unwrap();
    assert_eq!(next(&stream).await.seq, 2);
    let refused =
        |seq| Msg::Refused(Refused { seq, kind: ErrorKind::Transient, why: "gc".into(), cast: vec![] });
    let ((), ()) = (stream.send(refused(1)).await.unwrap(), stream.send(refused(2)).await.unwrap());
    let (packed, settled) = (p.packed.clone(), tokio::spawn(async move { p.settled().await }));
    let (one, two) = (next(&stream).await, next(&stream).await);
    let (new, span) = (one.packs[0].id, packed.lock().unwrap()[&hash].0);
    assert_eq!((one.seq, two.seq, one.pending.len(), span.pack, new != pack), (1, 2, 0, new, true));
    assert_eq!(&crate::storage::read_blob(&store, span, 0..9).await.unwrap()[..], b"state");
    stream.send(Msg::Ack { seq: 2, ids: 0..0, blocks: 0..0, siblings: vec![] }).await.unwrap();
    settled.await.unwrap().unwrap();
}

#[tokio::test]
async fn the_files_of_one_part_upload_in_parallel_and_join_it_at_publish() {
    let ((mut p, coordinator, _node), s) = (publisher().await, fg_testkit::TempStore::default());
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    s.faults.inject(fg_testkit::Op::Put, "", fg_testkit::Action::Block);
    let (mut ids, soon) = (vec![], std::time::Duration::from_secs(5));
    for i in 0..2 {
        let id: ArrayRef = Arc::new(StringArray::from(vec![format!("r{i}")]));
        let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![i])]));
        let rows = RecordBatch::try_from_iter([("_id", id), ("_pos", pos)]).unwrap();
        ids.push(tokio::time::timeout(soon, p.rows(&store, &rows)).await.expect("a PUT runs on").unwrap());
    }
    let cells = p.write(&store, run(&[0, 1], &[]), &[], (Key([2; 16]), false));
    tokio::time::timeout(soon, cells).await.expect("a cell run's PUT runs on").unwrap();
    let errors =
        ["_id", "column", "error_type", "message", "traceback"].map(|n| (n, StringArray::from(vec![n])));
    let errors = errors.map(|(n, c)| (n, Arc::new(c) as ArrayRef));
    p.errors_to = Some((crate::storage::ERRORS, fg_model::ids::JobId(7), TableId(9), (4, 0)));
    p.fail(RecordBatch::try_from_iter(errors).unwrap());
    tokio::time::timeout(soon, p.write_errors(&store)).await.expect("records' PUT runs on").unwrap();
    fg_testkit::eventually(soon, async || s.faults.blocked() == 4).await;
    assert!(!p.is_idle() && p.provides().len() == 4, "files whose PUT runs wait for the next part");
    s.faults.clear("");
    p.publish(Round::Interval).await.unwrap();
    let stream = coordinator.accept().await.unwrap();
    let Some(Msg::Ids(_)) = stream.recv().await.unwrap() else { panic!("ids first") };
    let part = next(&stream).await;
    assert_eq!(part.files.iter().map(|f| f.id).collect::<Vec<_>>(), ids, "in write order");
    assert_eq!((part.cells.len(), part.errors.len()), (1, 1));
}

#[tokio::test]
async fn an_interval_publish_returns_while_its_puts_run_and_its_part_follows_them() {
    let (mut p, coordinator, _node) = publisher().await;
    let s = Box::leak(Box::new(fg_testkit::TempStore::default()));
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    s.faults.inject(fg_testkit::Op::Put, "", fg_testkit::Action::Block);
    p.write(&store, run(&[0, 1, 2], &[]), &[], (Key([2; 16]), false)).await.unwrap();
    let wait = std::time::Duration::from_secs(2);
    let published = tokio::time::timeout(wait, p.publish(Round::Interval)).await;
    assert!(published.is_ok_and(|s| s.unwrap() == 1), "the lease goes on while its part's PUTs run");
    let stream = coordinator.accept().await.unwrap();
    let early = tokio::time::timeout(std::time::Duration::from_millis(200), stream.recv()).await;
    assert!(early.is_err(), "a part never goes before its files landed");
    s.faults.clear("");
    let part = next(&stream).await;
    assert_eq!((part.seq, part.cells.len()), (1, 1), "the part goes out once its file landed");
}

#[tokio::test]
async fn a_rounds_yields_append_to_one_fragment() {
    let (mut p, coordinator, _node) = publisher().await;
    let rows = |ids: &[&str], at: i64| {
        let pos: Vec<Pos> = (0..ids.len() as i64).map(|i| Pos(vec![at, i])).collect();
        let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
        RecordBatch::try_from_iter([("_id", id), ("_pos", Arc::new(Pos::to_arrow(&pos)) as ArrayRef)])
            .unwrap()
    };
    let (f, first) = p.append(&store(), &rows(&["a", "b"], 1)).await.unwrap();
    let (g, _) = p.append(&store(), &rows(&["x"], 0)).await.unwrap(); // another bucket, below a and b
    assert_ne!(g, f, "a fragment stays in _pos order: rows below its last open another");
    assert_eq!(p.append(&store(), &rows(&["c"], 2)).await.unwrap(), (f, 2), "the same file, after a and b");
    p.publish(Round::Interval).await.unwrap();
    let s = coordinator.accept().await.unwrap();
    let Some(Msg::Ids(_)) = s.recv().await.unwrap() else { panic!("ids first") };
    let files = next(&s).await.files.iter().map(|f| (f.id, f.rows)).collect::<Vec<_>>();
    assert_eq!((first, files), (0, vec![(f, 3), (g, 1)]), "one fragment per chain and round, not per yield");
}

#[tokio::test]
async fn a_round_of_several_tables_starts_every_tables_put_before_waiting_on_any() {
    let ((mut p, _coordinator, node), s) = (publisher().await, fg_testkit::TempStore::default());
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let sibling =
        Publisher::new(GenId(1), TableId(4), node.open("publish/1/4").await.unwrap(), p.outbox.sibling());
    p.siblings.push(sibling);
    s.faults.inject(fg_testkit::Op::Put, "", fg_testkit::Action::Block);
    for i in 0..2 {
        let id: ArrayRef = Arc::new(StringArray::from(vec![format!("r{i}")]));
        let rows = RecordBatch::try_from_iter([
            ("_id", id),
            ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![i])])) as _),
        ]);
        let to = if i == 0 { &mut p } else { &mut p.siblings[0] };
        to.append(&store, &rows.unwrap()).await.unwrap();
    }
    let round = tokio::spawn(async move { p.publish_all(Round::Now).await.map(|_| p) });
    let soon = std::time::Duration::from_secs(5);
    fg_testkit::eventually(soon, async || s.faults.blocked() == 2).await; // a loop's policy and samples
    s.faults.clear("");
    drop(round);
}

/// A loop member writing table `.0`: on its first round (no input) or on rows of `.1`, one row.
struct Member(TableId, Option<TableId>, bool);
impl Member {
    async fn put(&mut self, sink: &mut Sink) -> Result<()> {
        let (id, pos): (ArrayRef, ArrayRef) = (
            Arc::new(arrow_array::StringArray::from(vec![format!("{}", self.0.0)])),
            Arc::new(fg_model::ids::Pos::to_arrow(&[fg_model::ids::Pos(vec![self.0.0 as i64])])),
        );
        let batch = RecordBatch::try_from_iter([("_id", id), ("_pos", pos)])?;
        let file = sink.rows(&batch).await?;
        sink.downstream(Msg::Rows { batch, file }).await;
        self.2 = true;
        Ok(())
    }
}
impl Driver for Member {
    fn inputs(&self) -> Vec<InputSpec> {
        self.1.iter().map(|&table| InputSpec { table, ordered: false, columns: vec![] }).collect()
    }
    fn event<'a>(&'a mut self, ev: Event, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(
            async move { if matches!(ev.msg, Msg::Rows { .. }) { self.put(sink).await } else { Ok(()) } },
        )
    }
    fn round<'a>(&'a mut self, sink: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { if self.1.is_none() && !self.2 { self.put(sink).await } else { Ok(()) } })
    }
    fn finish<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn done(&self) -> bool {
        self.2
    }
    fn writes(&self) -> Option<TableId> {
        Some(self.0)
    }
}
#[tokio::test]
async fn a_lease_writing_two_tables_routes_rows_and_publishes_their_parts_together() {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let (outbox, (t1, t2)) = (Outbox::new(Window::new(1 << 20), 1..99), (TableId(1), TableId(2)));
    let p1 = Publisher::new(GenId(1), t1, node.open("publish/1/1").await.unwrap(), outbox.clone());
    let p2 = Publisher::new(GenId(1), t2, node.open("publish/1/2").await.unwrap(), outbox.sibling());
    // Member 2 reads member 1's table inside the lease; the feed brings nothing and stays open.
    let drivers: Vec<Box<dyn Driver>> =
        vec![Box::new(Member(t1, None, false)), Box::new(Member(t2, Some(t1), false))];
    let ((out, mut live1), (out2, mut live2), (_feeding, feed)) =
        (mpsc::channel(8), mpsc::channel(8), mpsc::channel(8));
    let mut sink = Sink::new(store(), p1, out, Duration::from_millis(10));
    sink.tables(vec![(p2, out2)], BTreeSet::from([t1]));
    let done = tokio::spawn(async move {
        let _node = node;
        drive(drivers, (feed, &[]), sink, (&outbox, DEADLINE * 10)).await
    });
    // Each table's followers get its rows live, before any part is acked.
    for (t, live) in [(t1, &mut live1), (t2, &mut live2)] {
        let got = tokio::time::timeout(DEADLINE * 10, live.recv()).await;
        let Ok(Some(Msg::Rows { batch, .. })) = got else { panic!("live rows of table {t:?}: {got:?}") };
        assert_eq!(batch.column(0).as_string::<i32>().value(0), format!("{}", t.0));
    }
    // The coordinator acks every part and keeps (table, files, deps) of those with files.
    let parts = Arc::new(std::sync::Mutex::new(vec![]));
    for _ in 0..2 {
        let s = tokio::time::timeout(DEADLINE * 10, coordinator.accept()).await.unwrap().unwrap();
        let parts = parts.clone();
        tokio::spawn(async move {
            while let Ok(Some(msg)) = s.recv().await {
                let Msg::Part(p) = msg else { continue };
                let files: Vec<FileId> = p.files.iter().map(|f| f.id).collect();
                if !files.is_empty() {
                    parts.lock().unwrap().push((p.table, files, p.deps.clone()));
                }
                drop(s.send(Msg::Ack { seq: p.seq, ids: 0..0, blocks: 0..0, siblings: vec![] }).await);
            }
        });
    }
    let last = tokio::time::timeout(DEADLINE * 10, done).await.expect("the lease ends").unwrap().unwrap();
    assert_eq!(last.iter().map(|l| l.0).collect::<Vec<_>>(), [t1, t2], "one stream per table");
    let mut parts = parts.lock().unwrap().clone();
    parts.sort_by_key(|p| p.0);
    let [(a, fa, da), (b, fb, db)] = &parts[..] else { panic!("one part with rows per table: {parts:?}") };
    assert_eq!((*a, *b), (t1, t2), "member 2 wrote on member 1's routed row");
    assert!(fb.iter().all(|f| da.contains(f)) && fa.iter().all(|f| db.contains(f)), "{parts:?}");
}

#[tokio::test]
async fn write_cell_run_at_skips_duplicate_put_when_same_edge_exists() {
    let dir = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(dir.faults.clone()), &dir.url).unwrap();
    let (ek, gk) = (Key([0x11; 16]), Key([0x22; 16]));
    let mut w = CellWriter::new("y", ek);
    let vals: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![10, 20, 30]));
    w.push(FileId(1), &[0, 1, 2], &[Key([1; 16]), Key([2; 16]), Key([3; 16])], &[], vals).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f1 =
        crate::storage::write_cell_run_at(&store, TableId(1), FileId(2), &run, &[], Some((ek, Some(gk))))
            .await
            .unwrap();
    let _ = dir.faults.take_requests();
    let refs: Vec<(usize, crate::storage::Ref)> = (0..3)
        .map(|i| {
            (
                i,
                crate::storage::Ref {
                    table: TableId(1),
                    file: FileId(2),
                    row: i as u32,
                    edge: Some((ek, gk)),
                },
            )
        })
        .collect();
    let f2 =
        crate::storage::write_cell_run_at(&store, TableId(1), FileId(3), &run, &refs, Some((ek, Some(gk))))
            .await
            .unwrap();
    let reqs = dir.faults.take_requests();
    assert_eq!(
        fg_testkit::Counts::of(&reqs).put,
        0,
        "100% cache hit at identical (edge, group) must not re-PUT duplicate edge file"
    );
    assert_eq!(f2.size, f1.size, "reused edge FileRef size must match disk");
    assert_eq!(f2.tail, f1.tail, "reused edge FileRef tail range must match disk");
    let path = object_store::path::Path::from(fg_model::edge::edge_path(ek, gk));
    let probed = fg_store::lancefile::probe_lsm_slice(
        &store,
        &path,
        f2.tail.clone(),
        &[Key([1; 16]), Key([2; 16]), Key([3; 16])],
    )
    .await
    .unwrap();
    assert_eq!(probed.len(), 3, "LSM probe using reused FileRef tail must succeed for all 3 keys");
}
