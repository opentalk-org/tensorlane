use super::*;
use crate::cell::{cell_keys, tests::rows};
use arrow_array::{ArrayRef, Int64Array, cast::AsArray, types::Int64Type};
use fg_link::{Carrier, Fault, Faults, Link, pair};
use fg_logic::ir::OpSpec;
use fg_model::{record::File, wire::Mark};
use std::sync::Arc;

/// A worker link answering each call with `f(x)`.
pub(crate) async fn worker(faults: &Faults, f: impl Fn(&[i64]) -> Msg + Send + 'static) -> Link {
    let (node, w) = pair(Carrier::Mem(faults.clone())).await.unwrap();
    tokio::spawn(async move {
        let s = w.accept().await.unwrap();
        while let Ok(Some(Msg::Call(c))) = s.recv().await {
            s.send(f(c.args.column(0).as_primitive::<Int64Type>().values())).await.unwrap();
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
        false => Msg::Batch(RecordBatch::try_from_iter([("y", y)]).unwrap()),
    }
}

/// Slots over worker links, respawning with `spawn`.
pub(crate) async fn slots<'a>(links: &[Link], op: &OpSpec, spawn: Option<Spawn<'a>>) -> Slots<'a> {
    let mut started = vec![];
    for l in links {
        started.push((l.open(&Driver::stream(op)).await.unwrap(), None));
    }
    Slots::new(started, spawn)
}

type Edges = (mpsc::Sender<Msg>, mpsc::Receiver<Msg>, Link);

/// How long a lease of these tests waits on the coordinator.
const DEADLINE: Duration = Duration::from_millis(200);

/// Drives stages over their worker links in the background: the input, the output edge and the
/// coordinator's end of the publish link.
pub(crate) async fn start(stages: Vec<(Stage, Vec<Link>)>, store: Store) -> Edges {
    let (tx, rx, coordinator, _) = lease(stages, store).await;
    (tx, rx, coordinator)
}

/// `start`, with the lease's outcome.
async fn lease(
    stages: Vec<(Stage, Vec<Link>)>,
    store: Store,
) -> (mpsc::Sender<Msg>, mpsc::Receiver<Msg>, Link, tokio::task::JoinHandle<Result<()>>) {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 20), 1..99);
    let p = Publisher::new(GenId(1), TableId(1), node.open("publish").await.unwrap(), outbox.clone());
    let mut drivers = vec![];
    for (st, links) in stages {
        let slots = slots(&links, &st.op, None).await;
        drivers.push(Driver::new(st, store.clone(), slots));
    }
    let ((tx, input), (out, rx)) = (mpsc::channel(8), mpsc::channel(8));
    let hour = Duration::from_secs(3600);
    let done = tokio::spawn(async move {
        let _node = node;
        drive(store, &drivers, input, p, out, hour, (&outbox, DEADLINE)).await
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
    let (tx, mut out, _c) = start(vec![(st, vec![worker(&slow, double).await, fast])], store()).await;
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
    let (tx, mut out, _c) = start(vec![(st, vec![worker(&held, double).await])], store()).await;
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
    let (keys, values) = (cell_keys(&st, &input).unwrap(), Arc::new(Int64Array::from(vec![2])));
    let mut w = fg_store::cellrun_io::CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0], &keys[..1], &[], values).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = fg_store::cellrun_io::write(&store, TableId(1), FileId(40), &run).await.unwrap();
    st.cache.push(File {
        table_id: TableId(1),
        id: FileId(40),
        fragment: FileId(4),
        column_name: Some("y".into()),
        op_key: Some(run.op_key),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: f.tail.start,
        tail_end: f.tail.end,
    });
    let (tx, mut out, _c) = start(vec![(st, vec![worker(&Faults::default(), double).await])], store).await;
    tx.send(Msg::Rows { batch: input, file: FileId(5) }).await.unwrap();
    tx.send(Msg::Mark(Mark::End)).await.unwrap();
    assert_eq!(next(&mut out).await, [2], "only the computed row goes downstream");
}

#[tokio::test]
async fn a_lease_the_coordinator_never_acks_fails_at_its_deadline() {
    let (st, input) = rows(&[(5, 0, 1)]);
    let (tx, _out, _held, done) =
        lease(vec![(st, vec![worker(&Faults::default(), double).await])], store()).await;
    tx.send(Msg::Rows { batch: input, file: FileId(5) }).await.unwrap();
    drop(tx);
    let failed = tokio::time::timeout(Duration::from_secs(5), done).await.expect("no hang").unwrap();
    assert!(matches!(failed, Err(fg_model::Error::Failed(e)) if e.contains("coordinator")));
}
