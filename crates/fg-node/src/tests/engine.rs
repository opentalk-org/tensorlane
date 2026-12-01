use super::*;
use crate::cell::{Column, Stage, tests::rows};
use crate::procs::Slots;
use arrow_array::{ArrayRef, Int64Array, cast::AsArray, types::Int64Type};
use fg_link::{Carrier, Fault, Faults, Link, pair};
use fg_model::wire::{Mark, Region, Round};
use fg_model::{ids::GenId, record::File};

/// A worker link serving one call per stream: `f(x)` then `Mark::End`.
pub(crate) async fn worker(faults: &Faults, f: impl Fn(&[i64]) -> Msg + Send + Sync + 'static) -> Link {
    let (node, w) = pair(Carrier::Mem(faults.clone())).await.unwrap();
    let f = Arc::new(f);
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            let f = f.clone();
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let reply = f(c.args.column(0).as_primitive::<Int64Type>().values());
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

type Started = (mpsc::Sender<Msg>, mpsc::Receiver<Msg>, Link, tokio::task::JoinHandle<Result<u64>>);

/// Drives stages over their worker links in the background: the input, the output edge, the
/// coordinator's end of the publish link and the lease's outcome.
pub(crate) async fn start(stages: Vec<(Stage, Vec<Link>)>, store: Store) -> Started {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..99);
    let p = Publisher::new(GenId(1), TableId(1), node.open("publish").await.unwrap(), outbox.clone());
    let columns = stages.into_iter().map(|(st, links)| column(st, links, store.clone())).collect();
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Cell::new(TableId(1), columns, None))];
    let ((tx, input), (out, rx), (events, feed)) = (mpsc::channel(8), mpsc::channel(8), mpsc::channel(8));
    tokio::spawn(crate::feed::follow(TableId(1), None, input, events, None));
    let sink = Sink::new(store, p, out, Duration::from_secs(3600));
    let done = tokio::spawn(async move {
        let _node = node;
        drive(drivers, feed, sink, (&outbox, DEADLINE)).await
    });
    (tx, rx, coordinator, done)
}

/// The `x` of the next output, or `[-1]` for a void.
async fn next(out: &mut mpsc::Receiver<Msg>) -> Vec<i64> {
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
    let keys = crate::stamp::cell_keys(&st.op.op_key, &st.constants, &st.params, &input).unwrap();
    let mut w = fg_store::cellrun_io::CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0], &keys[..1], &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = fg_store::cellrun_io::write(&store, TableId(1), FileId(40), &run).await.unwrap();
    st.cache.push(cache(f.tail.clone(), run.op_key));
    let (tx, mut out, c, _) = start(vec![(st, vec![worker(&Faults::default(), double).await])], store).await;
    tx.send(Msg::Rows { batch: input, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Mark(Mark::End)).await.unwrap();
    assert_eq!(next(&mut out).await, [2], "only the computed row goes downstream");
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
async fn a_steal_gives_up_the_fragments_not_started() {
    let queue = crate::feed::Fragments::new(vec![FileId(4), FileId(5), FileId(6), FileId(7)], true);
    assert_eq!(queue.next().await, Some(FileId(4)));
    let ahead = tokio::time::timeout(Duration::from_millis(50), queue.next()).await;
    assert!(ahead.is_err(), "5 opens only once a driver started 4");
    let ((control, rx), (replies, mut stolen)) = (mpsc::channel(1), mpsc::channel(1));
    let at = (GenId(1), TableId(1));
    tokio::spawn(answer(rx, at, queue.clone(), Some(replies), mpsc::channel(1).0));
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
    // Two calls in flight make slices of two rows; row 4 holds its call until `go`.
    let ((mut st, batch), (go, gate)) =
        (rows(&[(5, 0, 1), (5, 1, 2), (5, 2, 4), (5, 3, 5)]), std::sync::mpsc::channel());
    let gate = Arc::new(std::sync::Mutex::new(gate));
    let f = move |x: &[i64]| (x == [4] && gate.lock().unwrap().recv().is_ok(), double(x)).1;
    st.slots = 2;
    let links = vec![worker(&Faults::default(), f.clone()).await, worker(&Faults::default(), f).await];
    let (tx, mut out, _c, _) = start(vec![(st, links)], store()).await;
    tx.send(Msg::Rows { batch, file: FileId(5) }).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), next(&mut out)).await;
    assert_eq!(first.expect("the slice ahead of a slow row goes out"), [1, 2]);
    go.send(()).unwrap();
    assert_eq!(next(&mut out).await, [4, 5]);
}
