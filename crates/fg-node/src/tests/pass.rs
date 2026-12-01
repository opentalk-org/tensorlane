//! What a Range call reads again (`pass.rs`): held rows, rows past the hold, and hashes kept
//! until the worker reports them read.
use super::tests::{Reduce, Sunk, Worker, rows, run, spec};
use super::*;
use arrow_array::{ArrayRef, LargeBinaryArray, RecordBatch};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_model::ids::{FileId, Pos};
use std::{sync::Mutex, time::Duration, time::Instant};

#[tokio::test]
async fn links_hold_the_rows_the_worker_consumed() {
    // All six rows go out at once; each checkpoint's link ends at the rows read before it.
    let s = run(&Arc::new(Worker::default()), Start::default(), 0, (6, HOLD, false)).await;
    let his: Vec<_> = s.links().iter().map(|l| l.reads.first().and_then(|r| r.hi.clone())).collect();
    assert_eq!(his[..3], [Some(Pos(vec![0, 2])), Some(Pos(vec![0, 4])), Some(Pos(vec![0, 6]))]);
}
#[tokio::test]
async fn second_passes_and_restarts_past_the_hold_read_the_store_again() {
    let ys =
        |s: &Sunk| s.0.iter().map(|b| b.column(0).as_primitive::<Int64Type>().value(0)).collect::<Vec<_>>();
    let s = run(&Arc::new(Worker(Mutex::default(), Some(9), 1, true)), Start::default(), 1, (1, HOLD, false))
        .await;
    assert_eq!(ys(&s), [1, 2, 3, 4, 5, 6, 1, 2, 3, 4, 5, 6].map(|x| 10 * x), "pass 1 from the store");
    assert!(s.outs("Chain").last().unwrap().contains("Returned"));
    // Holding nothing, the restart after link 0 reads rows 3.. from the store, and live rows it
    // already sent are not sent twice.
    let w = Arc::new(Worker(Mutex::default(), Some(3), 1, false));
    let s = run(&w, Start::default(), 1, (1, 0, false)).await;
    assert_eq!((ys(&s), w.0.lock().unwrap().len()), ([1, 2, 3, 4, 5, 6].map(|x| 10 * x).to_vec(), 2));
}
#[tokio::test]
async fn unreported_live_rows_keep_only_their_hashes() {
    // Live rows (in no stored file) decoded off the wire, their columns in one buffer with a wide
    // column: until the worker reports them read, only their `_pos` and `__fg_h` stay held.
    let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
    let mut r = Range::new(spec(0, false), w.clone(), Start::default());
    r.hold = 1 << 20;
    for x in 1..=6 {
        let pad = Arc::new(LargeBinaryArray::from_vec(vec![&[7u8; 512 << 10][..]])) as ArrayRef;
        let mut cols: Vec<(String, ArrayRef)> = vec![("pad".into(), pad)];
        let b = rows(&[x]);
        cols.extend(b.schema().fields().iter().map(|f| f.name().clone()).zip(b.columns().iter().cloned()));
        let (batch, file) = (RecordBatch::try_from_iter(cols).unwrap(), FileId(900 + x as u64));
        let Msg::Rows { batch, .. } =
            Msg::decode(Msg::Rows { batch, file }.encode().unwrap().into()).unwrap()
        else {
            panic!("rows")
        };
        r.feed(Event::Rows { input: 0, batch, file }, s).await.unwrap();
    }
    r.feed(Event::End { input: 0 }, s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while r.status == ChainStatus::Open {
        assert!(Instant::now() < end, "the reduce returns");
        tokio::task::yield_now().await;
        r.replies(s, None).await.unwrap();
    }
    assert!(s.outs("Chain").last().unwrap().contains("Returned"));
    assert_eq!(
        w.1.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "6 rows' hashes fit the hold: no store read"
    );
}
#[tokio::test]
async fn unreported_reads_past_the_hold_are_hashed_from_the_store() {
    // Kept in memory or read again from the store, the link hashes the same rows.
    let mut seen = vec![];
    for hold in [HOLD, 1] {
        let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
        let mut r = Range::new(spec(0, false), w.clone(), Start::default());
        r.hold = hold;
        for x in 1..=6 {
            r.feed(Event::Rows { input: 0, batch: rows(&[x]), file: FileId(100 + x as u64) }, s)
                .await
                .unwrap();
        }
        r.feed(Event::End { input: 0 }, s).await.unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while r.status == ChainStatus::Open {
            assert!(Instant::now() < end, "the reduce returns");
            tokio::task::yield_now().await;
            r.replies(s, None).await.unwrap();
        }
        assert!(s.outs("Chain").last().unwrap().contains("Returned"));
        seen.push((s.links()[0].input_digest, w.1.load(std::sync::atomic::Ordering::SeqCst)));
    }
    assert_eq!(seen[0].0, seen[1].0, "the same input digest");
    assert_eq!((seen[0].1, seen[1].1), (0, 1), "rows past the hold come from one store read");
}
#[tokio::test]
async fn a_small_value_rides_its_record_with_no_blob() {
    // A value of at most `INLINE` IPC bytes is held in its record (its catalog row): no pack.
    let (w, s) = (Arc::new(Reduce::default()), &mut Sunk::default());
    let mut r = Range::new(Spec { value: Some("v".into()), ..spec(0, false) }, w.clone(), Start::default());
    r.feed(Event::Rows { input: 0, batch: rows(&[1]), file: FileId(901) }, s).await.unwrap();
    r.feed(Event::End { input: 0 }, s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while r.status == ChainStatus::Open {
        assert!(Instant::now() < end, "the reduce returns");
        tokio::task::yield_now().await;
        r.replies(s, None).await.unwrap();
    }
    let values = s.outs("Value");
    assert!(values.len() == 1 && values[0].contains("Inline"), "{values:?}");
}
#[tokio::test]
async fn an_edit_of_a_row_a_closed_link_read_reopens_the_chain_at_that_link() {
    // Rows 1..4 close links 0 (rows 1, 2) and 1 (rows 3, 4). An edit replaces row 1 (x = 7):
    // once its writers passed row 1, the chain reopens at link 0 and reads 7, then 2..4 again.
    let (w, mut s) = (Arc::new(Worker::default()), Sunk::default());
    let mut r = Range::new(spec(0, false), w.clone(), Start::default());
    let end = Instant::now() + Duration::from_secs(5);
    for x in 1..=4 {
        r.feed(Event::Rows { input: 0, batch: rows(&[x]), file: FileId(100 + x as u64) }, &mut s)
            .await
            .unwrap();
        // Replies come one at a time (the call's credit holds the rest): wait for row x's checkpoint too.
        while s.0.len() < x as usize || s.links().len() < x as usize / 2 {
            assert!(Instant::now() < end, "row {x} not answered");
            r.replies(&mut s, None).await.unwrap();
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(s.links().len(), 2, "two closed links");
    let one = fg_model::ids::PosRange { lo: Pos(vec![0, 1]), hi: Pos(vec![0, 1]).successor() };
    r.edited(0, &[one]).unwrap();
    r.round(&mut s).await.unwrap(); // the edit's row has not come: no reopen yet
    assert_eq!(w.0.lock().unwrap().len(), 1, "the reopen waits for the writers' mark");
    let (seven, at) = (rows(&[7]), rows(&[1]));
    let cols =
        [("x", seven.column(0).clone()), ("_pos", at.column(1).clone()), ("__fg_h", seven.column(2).clone())];
    let edited = RecordBatch::try_from_iter(cols).unwrap();
    r.feed(Event::Rows { input: 0, batch: edited, file: FileId(300) }, &mut s).await.unwrap();
    r.edge(0, fg_model::wire::Msg::Mark(fg_model::wire::Mark::Advanced(Pos(vec![0, 2])))).unwrap();
    r.round(&mut s).await.unwrap();
    r.finish(&mut s).await.unwrap();
    let ys: Vec<i64> = s.0.iter().map(|b| b["y"].as_primitive::<Int64Type>().value(0)).collect();
    assert_eq!(ys, [10, 20, 30, 40, 70, 20, 30, 40], "the call ran again from link 0 over the edited row");
    assert_eq!(w.0.lock().unwrap().len(), 2);
    assert!(s.outs("Void").len() >= 2, "the closed links' old rows are voided: {:?}", s.outs("Void"));
}

#[tokio::test]
async fn a_per_row_call_over_a_stream_is_fed_each_pass_it_opens() {
    // A row op taking a stream (`below(t.x, s)`) failed: its calls had no feeder for `Pass`.
    use fg_model::wire::{Call, Mark, Pass};
    let (_s, store, lease) = crate::feed::tests::committed(&["s"]).await;
    let s = crate::bucket::Stream {
        param: "xs".into(),
        table: "s".into(),
        id: lease.heads[0].1,
        columns: vec![],
    };
    let feeds = Arc::new(pass::Feeds { streams: vec![s], store, lease: Arc::new(lease) });
    let (node, w) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    tokio::spawn(async move {
        let s = w.accept().await.unwrap();
        let Ok(Some(Msg::Call(c))) = s.recv().await else { panic!("a call") };
        let mut read = vec![c.streams.len() as i64];
        for _ in 0..2 {
            s.send(Msg::Pass(Pass { param: "xs".into() })).await.unwrap();
            let mut n = 0;
            while let Ok(Some(Msg::Input(i))) = s.recv().await {
                n += i.body.num_rows() as i64;
                if i.end {
                    break;
                }
            }
            read.push(n);
        }
        let read: ArrayRef = Arc::new(arrow_array::Int64Array::from(read));
        s.send(Msg::Batch(RecordBatch::try_from_iter([("value", read)]).unwrap())).await.unwrap();
        s.send(Msg::Mark(Mark::End)).await.unwrap();
    });
    let slots = crate::procs::Slots::over(vec![node]).fed(Some(feeds));
    let op = fg_logic::ir::OpSpec::new("below", fg_model::ids::Key([3; 16]), "python", "m:below");
    let params =
        [("xs".to_owned(), fg_logic::ir::Param::Stream { table: "s".into(), column: None, fields: vec![] })];
    let args = RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
    let call: Call = crate::stamp::call(&op, fg_model::ids::Key([1; 16]), args, &params);
    let call = slots.call(call).await.unwrap();
    let mut got = vec![];
    while let Some(m) =
        tokio::time::timeout(Duration::from_secs(10), call.recv()).await.expect("fed").unwrap()
    {
        got.push(m);
    }
    let [Msg::Batch(b)] = &got[..] else { panic!("only the answer reaches the caller: {got:?}") };
    assert_eq!(
        b.column(0).as_primitive::<Int64Type>().values(),
        &[1, 2, 2],
        "1 stream; each pass is s's 2 rows"
    );
}
/// A worker that opens its pass once `.0` is notified, then takes its input and says nothing.
struct Late(Arc<Notify>, std::sync::atomic::AtomicBool);
impl Reply for Late {
    fn send(&self, _: Msg) -> futures::future::BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn recv(&self) -> futures::future::BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async {
            if self.1.swap(true, std::sync::atomic::Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            self.0.notified().await;
            Ok(Some(Msg::Pass(fg_model::wire::Pass { param: "xs".into() })))
        })
    }
}
struct Opens(Arc<Notify>);
impl Host for Opens {
    fn call(&self, _: Call) -> futures::future::BoxFuture<'_, Result<Box<dyn Reply>>> {
        let late = Late(self.0.clone(), Default::default());
        Box::pin(std::future::ready(Ok(Box::new(late) as Box<dyn Reply>)))
    }
    fn blob<'a>(&'a self, _: &'a str) -> futures::future::BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(std::future::ready(Ok(vec![])))
    }
}
#[tokio::test]
async fn a_single_stream_call_takes_no_input_before_its_worker_opens_its_pass() {
    // It holds its row and takes no next event (those wait in the feed with their edge credit,
    // O-D5), but returns: the lease's rounds and wakes go on meanwhile.
    let (open, s) = (Arc::new(Notify::new()), &mut Sunk::default());
    let mut r = Range::new(spec(0, false), Arc::new(Opens(open.clone())), Start::default());
    let row = Event::Rows { input: 0, batch: rows(&[1]), file: FileId(101) };
    tokio::time::timeout(Duration::from_secs(5), r.feed(row, &mut *s)).await.expect("it returns").unwrap();
    assert!(!r.takes(), "no next event before the pass");
    open.notify_one();
    let end = Instant::now() + Duration::from_secs(5);
    while !r.takes() {
        assert!(Instant::now() < end, "opened, it sends the row and takes the next");
        r.replies(&mut *s, None).await.unwrap();
        tokio::task::yield_now().await;
    }
}

#[test]
fn held_rows_of_one_file_join_the_last_event_up_to_64_rows() {
    let row = |i: i64| Arc::new(arrow_array::Int64Array::from(vec![i])) as ArrayRef;
    let ev = |i: i64, file: u64| {
        let batch = RecordBatch::try_from_iter([("x", row(i))]).unwrap();
        Event::Rows { input: 0, batch, file: FileId(file) }
    };
    let mut held = (std::collections::VecDeque::new(), 0);
    (0..100).for_each(|i| super::rewind::replayable(&mut held, &ev(i, 1)));
    super::rewind::replayable(&mut held, &ev(100, 2));
    let rows = |e: &Event| match e {
        Event::Rows { batch, file, .. } => (batch.num_rows(), file.0),
        Event::End { .. } => (0, 0),
    };
    let got: Vec<_> = held.0.iter().map(rows).collect();
    assert_eq!(got, [(64, 1), (36, 1), (1, 2)], "a new file starts its own event");
    let bytes: usize = (0..101).map(|i| size(&ev(i, 1))).sum();
    assert_eq!(held.1, bytes, "the hold counts each event's bytes");
}
