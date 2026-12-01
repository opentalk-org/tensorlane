use super::*;
use crate::cell::{Cell, Column, Stage, tests::rows};
use crate::procs::Slots;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use fg_link::{Carrier, Fault, Faults, Link, pair};
use fg_model::wire::{Mark, Region, Round};
use fg_model::{
    ids::{FileId, GenId},
    record::File,
};

/// A worker link serving one call per stream: `f(x)` then `Mark::End`.
pub(crate) async fn worker(faults: &Faults, f: impl Fn(&[i64]) -> Msg + Send + Sync + 'static) -> Link {
    let (node, w) = pair(Carrier::Mem(faults.clone())).await.unwrap();
    let f = Arc::new(f);
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            let f = f.clone();
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let (f, x) = (f.clone(), c.args.column(0).as_primitive::<Int64Type>().values().to_vec());
                let reply = tokio::task::spawn_blocking(move || f(&x)).await.unwrap(); // f may block
                let end = !matches!(reply, Msg::Error { .. });
                if s.send(reply).await.is_ok() && end {
                    drop(s.send(Msg::Mark(Mark::End)).await);
                }
            });
        }
    });
    node
}

/// `2x`, or a `ValueError` when x is 3.
pub(crate) fn double(x: &[i64]) -> Msg {
    let y: ArrayRef = Arc::new(Int64Array::from_iter_values(x.iter().map(|x| 2 * x)));
    let (type_name, message, traceback) = ("ValueError".into(), "x is 3".into(), "tb".into());
    match x.contains(&3) {
        true => Msg::Error { type_name, message, traceback },
        false => Msg::Batch(RecordBatch::try_from_iter([("value", y)]).unwrap()),
    }
}

/// A stage on worker links, retrying failed rows once.
pub(crate) fn column(mut st: Stage, links: Vec<Link>, store: Store) -> Column<'static> {
    st.op.exec.retries = 1;
    Column::new(st, store, Slots::over(links))
}

/// How long a lease of these tests waits on the coordinator.
const DEADLINE: Duration = Duration::from_millis(200);

type Started =
    (mpsc::Sender<Msg>, mpsc::Receiver<Msg>, Link, tokio::task::JoinHandle<Result<Vec<(TableId, u64)>>>);

/// Drives stages over their worker links in the background: the input, the output edge, the
/// coordinator's end of the publish link and the lease's outcome.
pub(crate) async fn start(stages: Vec<(Stage, Vec<Link>)>, store: Store) -> Started {
    start_with(stages, store, false).await
}

/// `start`, its live edge sending the merged `Advanced` marks on when `marks`.
async fn start_with(stages: Vec<(Stage, Vec<Link>)>, store: Store, marks: bool) -> Started {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..99);
    let p = Publisher::new(GenId(1), TableId(1), node.open("publish").await.unwrap(), outbox.clone());
    let columns = stages.into_iter().map(|(st, links)| column(st, links, store.clone())).collect();
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Cell::new(TableId(1), columns, &Default::default()))];
    let ((tx, input), (out, rx), (events, feed)) = (mpsc::channel(8), mpsc::channel(8), mpsc::channel(8));
    let (tagged, from) = mpsc::channel(8);
    let mut input: mpsc::Receiver<Msg> = input;
    tokio::spawn(async move {
        while let Some(msg) = input.recv().await {
            drop(tagged.send(Ok((GenId(1), msg))).await);
        }
    });
    let live = crate::feed::live::Live { rx: from, writers: vec![GenId(1)], ordered: true, marks };
    let edge = crate::feed::live::Edge::new(live, None, false);
    tokio::spawn(crate::feed::merge::follow(vec![(TableId(1), None, edge)], events, None));
    let sink = Sink::new(store, p, out, Duration::from_secs(3600));
    let done = tokio::spawn(async move {
        let _node = node;
        drive(drivers, feed, sink, (&outbox, DEADLINE)).await
    });
    (tx, rx, coordinator, done)
}

/// The `x` of the next output, or `[-1]` for a void.
pub(crate) async fn next(out: &mut mpsc::Receiver<Msg>) -> Vec<i64> {
    let Msg::Rows { batch, .. } = out.recv().await.unwrap() else { return vec![-1] };
    batch.column_by_name("x").unwrap().as_primitive::<Int64Type>().values().to_vec()
}

pub(crate) fn store() -> Store {
    let s = Box::leak(Box::new(fg_testkit::TempStore::default()));
    Store::new(Arc::new(s.faults.clone()), &s.url).unwrap()
}

#[tokio::test]
async fn calls_complete_in_seq_order() {
    let ((mut st, b1), (_, b2)) = (rows(&[(5, 0, 1)]), rows(&[(5, 1, 2)]));
    st.slots = 2;
    let (slow, (done, mut finished)) = (Faults::default(), mpsc::unbounded_channel());
    slow.inject("", Fault::Hold);
    let fast = worker(&Faults::default(), move |x| (done.send(()).unwrap(), double(x)).1).await;
    let (tx, mut out, _c, _) = start(vec![(st, vec![worker(&slow, double).await, fast])], store()).await;
    tx.send(Msg::Rows { batch: b1, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Rows { batch: b2, file: FileId(5) }).await.unwrap();
    finished.recv().await.unwrap();
    slow.clear("");
    assert_eq!([next(&mut out).await, next(&mut out).await], [[1], [2]], "the second finished first");
}

#[tokio::test]
async fn deletes_queue_behind_inflight_batches() {
    let ((st, b1), (_, b2), held) = (rows(&[(5, 0, 1)]), rows(&[(5, 1, 2)]), Faults::default());
    held.inject("", Fault::Hold);
    let (tx, mut out, _c, _) = start(vec![(st, vec![worker(&held, double).await])], store()).await;
    tx.send(Msg::Rows { batch: b1, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Void(vec![])).await.unwrap();
    tx.send(Msg::Rows { batch: b2, file: FileId(5) }).await.unwrap();
    fg_testkit::eventually(Duration::from_secs(5), async || tx.capacity() == 8).await;
    held.clear("");
    assert_eq!([next(&mut out).await, next(&mut out).await, next(&mut out).await], [[1], [-1], [2]]);
}

#[tokio::test]
async fn hits_are_never_reemitted() {
    let ((mut st, input), store) = (rows(&[(5, 0, 1), (5, 1, 2)]), store());
    let keys =
        crate::stamp::cell_keys(&st.op.op_key, &st.constants, (&st.params, &[]), &input, &Default::default())
            .unwrap();
    let mut w = fg_store::cellrun_io::CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0], &keys[..1], &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = fg_store::cellrun_io::write(&store, TableId(1), FileId(40), &run).await.unwrap();
    st.cache.push(cache(f.tail.clone(), run.op_key));
    let (tx, mut out, c, _) = start(vec![(st, vec![worker(&Faults::default(), double).await])], store).await;
    tx.send(Msg::Rows { batch: input, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Mark(Mark::End)).await.unwrap();
    assert_eq!(next(&mut out).await, [2], "only the computed row goes downstream");
    let Some(Msg::Mark(Mark::Hits(h))) = out.recv().await else { panic!("a notice names the hit") };
    assert_eq!(
        (h.column, h.run.id, h.rows),
        ("y".into(), FileId(40), vec![(fg_model::ids::Pos(vec![1]), 0)])
    );
    drop(tx);
    let s = c.accept().await.unwrap();
    let Some(Msg::Part(part)) = s.recv().await.unwrap() else { panic!("a part") };
    let [cells] = &part.cells[..] else { panic!("one run") };
    assert_eq!((cells.rows, cells.refs, part.round), (2, 1, Round::Now), "the hit is a reference");
}

/// Cache run `c40` of table 1 on fragment 4.
pub(crate) fn cache(tail: std::ops::Range<u64>, op_key: fg_model::ids::Key) -> File {
    let (table_id, id, fragment, column_name) = (TableId(1), FileId(40), FileId(4), Some("y".into()));
    let (tail_start, tail_end, extra) = (tail.start, tail.end, String::new());
    let (op_key, value_type, version, rows, size, retired) = (Some(op_key), None, 1, 1, 0, None);
    File {
        table_id,
        id,
        fragment,
        column_name,
        op_key,
        value_type,
        version,
        rows,
        tail_start,
        tail_end,
        size,
        retired,
        extra,
    }
}

#[tokio::test]
async fn a_lease_the_coordinator_never_acks_fails_at_its_deadline() {
    let (st, input) = rows(&[(5, 0, 1)]);
    let (tx, _out, _held, done) =
        start(vec![(st, vec![worker(&Faults::default(), double).await])], store()).await;
    tx.send(Msg::Rows { batch: input, file: FileId(5) }).await.unwrap();
    drop(tx);
    let failed = tokio::time::timeout(Duration::from_secs(5), done).await.expect("no hang").unwrap();
    assert!(matches!(failed, Err(fg_model::Error::Failed(e)) if e.contains("coordinator")));
}

#[tokio::test]
async fn followers_of_each_written_table_go_to_that_tables_push() {
    let (control, rx) = mpsc::channel(4);
    let ((a, mut to_a), (b, mut to_b)) = (mpsc::channel(4), mpsc::channel(4));
    let pushes = BTreeMap::from([(TableId(1), a), (TableId(2), b)]);
    let queue = crate::feed::Fragments::new(vec![], false);
    tokio::spawn(answer(rx, GenId(1), queue, None, (pushes, mpsc::channel(1).0)));
    let f = |g| fg_model::wire::Follower { generation: GenId(g), node: "n".into(), addr: "a".into() };
    let to = |t, g| Msg::Followers(fg_model::wire::Followers { table: TableId(t), followers: vec![f(g)] });
    control.send(to(2, 7)).await.unwrap();
    control.send(to(1, 8)).await.unwrap();
    let got = tokio::time::timeout(DEADLINE * 10, async { (to_b.recv().await, to_a.recv().await) }).await;
    let (Some(b), Some(a)) = got.expect("each push hears of its followers") else { panic!() };
    assert_eq!((b[0].generation, a[0].generation), (GenId(7), GenId(8)));
    assert!(to_b.try_recv().is_err(), "table 1's followers stay off table 2's push");
}

#[tokio::test]
async fn a_steal_gives_up_the_fragments_not_started() {
    let queue = crate::feed::Fragments::new(vec![FileId(4), FileId(5), FileId(6), FileId(7)], true);
    assert_eq!(queue.next().await, Some(FileId(4)));
    let ahead = tokio::time::timeout(Duration::from_millis(50), queue.next()).await;
    assert!(ahead.is_err(), "5 opens only once a driver started 4");
    let ((control, rx), (replies, mut stolen)) = (mpsc::channel(1), mpsc::channel(1));
    tokio::spawn(answer(rx, GenId(1), queue.clone(), Some(replies), (BTreeMap::new(), mpsc::channel(1).0)));
    let take = Region { fragments: Some(vec![FileId(4), FileId(6), FileId(7)]), ..Region::default() };
    control.send(Msg::Steal(fg_model::wire::Steal { generation: GenId(1), take })).await.unwrap();
    let Some(Msg::Stolen(s)) = stolen.recv().await else { panic!("Stolen") };
    assert_eq!(s.gave.fragments, Some(vec![FileId(6), FileId(7)]), "4 was opened already: it stays");
    queue.started();
    assert_eq!((queue.next().await, queue.left()), (Some(FileId(5)), 0));
}

/// A driver of table 1 that is done once it saw an event.
struct Once(bool);
impl Driver for Once {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: TableId(1), ordered: true, columns: vec![] }]
    }
    fn event<'a>(&'a mut self, _: Event, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.0 = true;
        Box::pin(std::future::ready(Ok(())))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn done(&self) -> bool {
        self.0
    }
}

#[tokio::test]
async fn a_lease_ends_once_its_drivers_are_done_though_its_input_is_open() {
    let (node, _coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..99);
    let p = Publisher::new(GenId(1), TableId(1), node.open("publish").await.unwrap(), outbox.clone());
    let sink = Sink::new(store(), p, mpsc::channel(8).0, Duration::from_secs(3600));
    let (feed, events) = mpsc::channel(8);
    let (batch, file) = (rows(&[(5, 0, 1)]).1, FileId(5));
    feed.send(Ok(Event { table: TableId(1), msg: Msg::Rows { batch, file } })).await.unwrap();
    let ended = tokio::time::timeout(
        DEADLINE * 10,
        drive(vec![Box::new(Once(false))], events, sink, (&outbox, DEADLINE)),
    );
    assert!(
        ended.await.is_ok(),
        "a loop member that returned ends its lease (its reader's input never ends)"
    );
    drop(feed);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_row_holds_back_only_its_slice() {
    // A slice per call (a row op starts at one row per call, and calls past a quick call's time
    // never grow); row 4 holds its call until `go`.
    let ((mut st, batch), (go, gate)) =
        (rows(&[(5, 0, 1), (5, 1, 2), (5, 2, 4), (5, 3, 5)]), std::sync::mpsc::channel());
    let gate = Arc::new(std::sync::Mutex::new(gate));
    let f = move |x: &[i64]| {
        std::thread::sleep(crate::batcher::QUICK + Duration::from_millis(5));
        (x == [4] && gate.lock().unwrap().recv().is_ok(), double(x)).1
    };
    st.slots = 2;
    let links = vec![worker(&Faults::default(), f.clone()).await, worker(&Faults::default(), f).await];
    let (tx, mut out, _c, _) = start(vec![(st, links)], store()).await;
    tx.send(Msg::Rows { batch, file: FileId(5) }).await.unwrap();
    let ahead =
        tokio::time::timeout(Duration::from_secs(5), async { [next(&mut out).await, next(&mut out).await] });
    assert_eq!(ahead.await.expect("the slices ahead of a slow row go out"), [[1], [2]]);
    go.send(()).unwrap();
    assert_eq!([next(&mut out).await, next(&mut out).await], [[4], [5]]);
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
        drive(drivers, feed, sink, (&outbox, DEADLINE * 10)).await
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
                drop(s.send(Msg::Ack { seq: p.seq, ids: 0..0, blocks: 0..0 }).await);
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
async fn a_cell_lease_passes_advanced_on_after_the_rows_before_it() {
    let ((st, b1), held) = (rows(&[(5, 0, 1)]), Faults::default());
    held.inject("", Fault::Hold);
    let (tx, mut out, _c, _) = start_with(vec![(st, vec![worker(&held, double).await])], store(), true).await;
    tx.send(Msg::Rows { batch: b1, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Mark(Mark::Advanced(fg_model::ids::Pos(vec![3])))).await.unwrap();
    fg_testkit::eventually(Duration::from_secs(5), async || tx.capacity() == 8).await;
    held.clear("");
    let mut seen = vec![];
    while seen.len() < 3 {
        let msg = tokio::time::timeout(DEADLINE * 25, out.recv()).await.expect("the marks come").unwrap();
        seen.push(match msg {
            Msg::Rows { batch, .. } => format!("rows {:?}", batch.column(0).len()),
            Msg::Mark(Mark::Advanced(p)) => format!("advanced {:?}", p.0),
            other => format!("{other:?}"),
        });
    }
    assert_eq!(seen, ["rows 1", "advanced [1]", "advanced [3]"], "no mark overtakes a row in flight");
}

/// Reads table `.1`, writing `.0` (a loop member) or none (a column of the lease's table); `.2`
/// tells it got an event of `.1`.
struct Ends(Option<TableId>, TableId, Arc<std::sync::atomic::AtomicBool>);
impl Driver for Ends {
    fn inputs(&self) -> Vec<InputSpec> {
        vec![InputSpec { table: self.1, ordered: false, columns: vec![] }]
    }
    fn event<'a>(&'a mut self, _: Event, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        self.2.store(true, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(())))
    }
    fn round<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn finish<'a>(&'a mut self, _: &'a mut Sink) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
    fn writes(&self) -> Option<TableId> {
        self.0
    }
}
#[tokio::test]
async fn the_feeds_end_of_a_loop_members_table_reaches_its_column_not_the_other_member() {
    let (node, _coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let (outbox, (t1, t2)) = (Outbox::new(Window::new(1 << 20), 1..99), (TableId(1), TableId(2)));
    let p = Publisher::new(GenId(1), t2, node.open("publish/1/2").await.unwrap(), outbox);
    let mut sink = Sink::new(store(), p, mpsc::channel(8).0, Duration::from_millis(10));
    let got: Vec<_> = (0..3).map(|_| Arc::new(std::sync::atomic::AtomicBool::new(false))).collect();
    // Member 1 reads member 2's table, which a column of table 2 makes the feed scan too.
    let mut drivers: Vec<Box<dyn Driver>> = vec![
        Box::new(Ends(Some(t1), t2, got[0].clone())),
        Box::new(Ends(Some(t2), t1, got[1].clone())),
        Box::new(Ends(None, t2, got[2].clone())),
    ];
    let reads: Vec<Vec<TableId>> =
        drivers.iter().map(|d| d.inputs().iter().map(|i| i.table).collect()).collect();
    let end = Event { table: t2, msg: Msg::Mark(Mark::End) };
    let mut got = async |from| {
        crate::feed::deliver(&mut drivers, &reads, &mut sink, (end.clone(), from)).await.unwrap();
        got.iter().map(|g| g.swap(false, std::sync::atomic::Ordering::SeqCst)).collect::<Vec<bool>>()
    };
    assert_eq!(got(None).await, [false, false, true], "member 1 reads table 2 until member 2 ends it");
    assert_eq!(got(Some(2)).await, [false, false, false], "nor does it take the column's rows of it again");
    assert_eq!(got(Some(1)).await, [true, false, true], "it takes them from member 2");
}
