use super::*;
use crate::chain::Stream;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, LargeBinaryArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_logic::ir::OpSpec;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::ChainKind;
use fg_model::wire::{ActorCall, CallStats, Checkpoint, Init, Mark, Pass, Return, Yield};
use futures::future::BoxFuture;
use std::{sync::Mutex, time::Duration, time::Instant};

fn one(name: &str, a: impl Array + 'static) -> RecordBatch {
    RecordBatch::try_from_iter([(name, Arc::new(a) as ArrayRef)]).unwrap()
}
type Replies = Result<Option<Msg>>;
type Answer = Box<dyn FnMut(Msg) -> Vec<Replies> + Send>;
/// A worker call: `.0` gives the replies to each message sent.
type Ret = Result<Box<dyn Reply>>;
type Queue = tokio::sync::Mutex<mpsc::UnboundedReceiver<Replies>>;
struct Fake(Mutex<(Answer, mpsc::UnboundedSender<Replies>)>, Queue);
impl Reply for Fake {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        let (answer, out) = &mut *self.0.lock().unwrap();
        answer(m).into_iter().for_each(|r| drop(out.send(r)));
        Box::pin(std::future::ready(Ok(())))
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async { self.1.lock().await.recv().await.unwrap_or(Ok(None)) })
    }
}
fn fake(first: Vec<Replies>, answer: impl FnMut(Msg) -> Vec<Replies> + Send + 'static) -> Ret {
    let (tx, rx) = mpsc::unbounded_channel();
    first.into_iter().for_each(|r| drop(tx.send(r)));
    Ok(Box::new(Fake(Mutex::new((Box::new(answer), tx)), rx.into())))
}
fn ret(read: u64, v: i64) -> Replies {
    Ok(Some(Msg::Return(Return { row: 0, read: vec![read], body: one("value", Int64Array::from(vec![v])) })))
}
fn ckpt(read: u64, n: i64) -> Replies {
    let body = one("state", LargeBinaryArray::from_vec(vec![&n.to_le_bytes()[..]]));
    Ok(Some(Msg::Checkpoint(Checkpoint { row: 0, read: vec![read], body })))
}
/// The calls made; the first `.2` calls die at row `.1`, or raise when they are actor calls; with
/// `.3` a call reads its stream twice.
#[derive(Default)]
struct Worker(Mutex<Vec<Call>>, Option<i64>, usize, bool);
impl Host for Worker {
    /// Each row read: `10x`, and a checkpoint of the count every 2 rows; at row `die` the
    /// process dies, which reads as out of memory.
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let state = |c: &ArrayRef| i64::from_le_bytes(c.as_binary::<i64>().value(0).try_into().unwrap());
        let (mut n, mut read) = (call.args.column_by_name("__fg_resume").map_or(0, state), 0);
        let mut calls = self.0.lock().unwrap();
        calls.push(call);
        let (die, twice) = (self.1.filter(|_| calls.len() <= self.2), self.3);
        let pass = || Ok(Some(Msg::Pass(Pass { param: "xs".into() })));
        Box::pin(std::future::ready(fake(vec![pass()], move |m| {
            let Msg::Input(i) = m else { return vec![] };
            let mut out = vec![];
            for &x in i.body.column_by_name("x").map_or(&[][..], |c| c.as_primitive::<Int64Type>().values()) {
                (n, read) = (n + 1, read + 1);
                if Some(n) == die {
                    out.push(Err(Error::Oom("died".into())));
                    return out;
                }
                let body = one("y", Int64Array::from(vec![10 * x]));
                out.push(Ok(Some(Msg::Yield(Yield { row: 0, read: vec![read], body }))));
                out.extend((n % 2 == 0).then(|| ckpt(read, n)));
            }
            match (i.end, twice && i.pass == 0) {
                (true, true) => (read, _) = (0, out.push(pass())),
                (true, false) => out.push(ret(read, n)),
                _ => {}
            }
            out
        })))
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let mut fails = self.2;
        Box::pin(std::future::ready(fake(vec![], move |_| match fails.checked_sub(1) {
            Some(left) => {
                let (type_name, message, traceback) = ("ValueError".into(), "flaky".into(), String::new());
                (fails = left, vec![Ok(Some(Msg::Error { type_name, message, traceback }))]).1
            }
            None => vec![
                ret(0, 1),
                ckpt(0, 7),
                Ok(Some(Msg::Stats(CallStats { worker_s: 0.0, gpu_seconds: 0.0 }))),
            ],
        })))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(std::future::ready(Ok(u64::from_str_radix(h, 16).unwrap().to_le_bytes().to_vec())))
    }
    fn rescan(&self, _: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        let msgs = [Msg::Rows { batch: rows(&[1, 2, 3, 4, 5, 6]), file: FileId(200) }, Msg::Mark(Mark::End)];
        Box::pin(futures::stream::iter(msgs.map(Ok)))
    }
}
/// Rows `x` at `[0, x]`.
fn rows(xs: &[i64]) -> RecordBatch {
    let h = FixedSizeBinaryArray::try_from_iter(xs.iter().map(|&x| [x as u8; 16])).unwrap();
    let pos = Pos::to_arrow(&xs.iter().map(|&x| Pos(vec![0, x])).collect::<Vec<_>>());
    let cols = [Arc::new(Int64Array::from(xs.to_vec())) as ArrayRef, Arc::new(pos), Arc::new(h)];
    RecordBatch::try_from_iter(["x", "_pos", "__fg_h"].into_iter().zip(cols)).unwrap()
}
#[derive(Default)]
/// Rows written, records put, per commit the rows of the last link, and the rows written at
/// each interval flush (an interval falls due when `.4.0` is notified; `.4.1` tells a flush).
struct Sunk(
    Vec<RecordBatch>,
    Vec<Out>,
    Vec<usize>,
    Vec<usize>,
    Arc<(tokio::sync::Notify, tokio::sync::Notify)>,
);
impl Sink for Sunk {
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>> {
        let (n, file) = (batch.num_rows() as u32, FileId(self.0.len() as u64 + 1));
        self.0.push(batch);
        Box::pin(std::future::ready(Ok(Loc { file, row: 0, n })))
    }
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<String>> {
        Box::pin(std::future::ready(Ok(format!("{:064x}", u64::from_le_bytes(bytes.try_into().unwrap())))))
    }
    fn put(&mut self, out: Out) {
        self.1.push(out);
    }
    fn commit(&mut self) -> BoxFuture<'_, Result<()>> {
        self.2.push(self.links().last().map_or(0, |l| l.rows.len()));
        Box::pin(std::future::ready(Ok(())))
    }
    fn due(&mut self) -> BoxFuture<'_, ()> {
        let due = self.4.clone();
        Box::pin(async move { due.0.notified().await })
    }
    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        self.3.push(self.0.len());
        self.4.1.notify_one();
        Box::pin(std::future::ready(Ok(())))
    }
}
impl Sunk {
    fn links(&self) -> Vec<LinkRecord> {
        self.1.iter().filter_map(|o| if let Out::Link(l) = o { Some(l.clone()) } else { None }).collect()
    }
    fn outs(&self, kind: &str) -> Vec<String> {
        self.1.iter().map(|o| format!("{o:?}")).filter(|o| o.starts_with(kind)).collect()
    }
}
fn spec(retries: u32, refresh: bool) -> Spec {
    let op = OpSpec::new("count", Key([3; 16]), "test", "count");
    let args = one("k", Int64Array::from(vec![1]));
    let streams = vec![Stream { param: "xs".into(), table: "t".into(), id: TableId(1), columns: vec![] }];
    let (kind, value) = (ChainKind::Stream, None);
    Spec { op, kind, streams, args, read_version: 1, value, retries, refresh }
}
/// A reduce: reads every row and reports it only when it returns; counts its store reads.
#[derive(Default)]
struct Reduce(Worker, std::sync::atomic::AtomicUsize);
impl Host for Reduce {
    fn call(&self, _: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let end = |m| matches!(m, Msg::Input(i) if i.end);
        let pass = Ok(Some(Msg::Pass(Pass { param: "xs".into() })));
        Box::pin(std::future::ready(fake(
            vec![pass],
            move |m| if end(m) { vec![ret(6, 21)] } else { vec![] },
        )))
    }
    fn actor(&self, init: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.actor(init)
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(h)
    }
    fn rescan(&self, t: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.0.rescan(t)
    }
}
/// A stream call over rows `x` at `[0, x]` read from file `f<100 + x>`, fed `chunk` rows at a time,
/// holding `hold` bytes for a replay; `refresh` recomputes the first stored link.
async fn run(
    w: &Arc<Worker>,
    start: Start,
    retries: u32,
    (chunk, hold, refresh): (usize, usize, bool),
) -> Sunk {
    let (mut r, mut s) = (Range::new(spec(retries, refresh), w.clone(), start), Sunk::default());
    r.hold = hold;
    let y = |s: &Sunk| s.0.last().map(|b| b.column(0).as_primitive::<Int64Type>().value(0));
    for xs in [1, 2, 3, 4, 5, 6].chunks(chunk) {
        let (x, batch) = (*xs.last().unwrap(), rows(xs));
        r.feed(Event::Rows { input: 0, batch, file: FileId(100 + x as u64) }, &mut s).await.unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while r.run.is_some() && (y(&s) < Some(10 * x) || (x % 2 == 0 && r.chain.i > 0)) {
            assert!(Instant::now() < end, "row {x} not answered");
            r.replies(&mut s, None).await.unwrap();
            tokio::task::yield_now().await;
        }
    }
    r.finish(&mut s).await.unwrap(); // ends the input
    s
}
#[tokio::test]
async fn an_edit_of_a_row_the_open_link_read_restarts_the_call_with_the_edited_row() {
    let (w, mut s) = (Arc::new(Worker::default()), Sunk::default());
    let mut r = Range::new(spec(0, false), w.clone(), Start::default());
    let ys =
        |s: &Sunk| s.0.iter().map(|b| b.column(0).as_primitive::<Int64Type>().value(0)).collect::<Vec<_>>();
    r.feed(Event::Rows { input: 0, batch: rows(&[1]), file: FileId(101) }, &mut s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while ys(&s).is_empty() {
        assert!(Instant::now() < end, "row 1 not answered");
        (r.replies(&mut s, None).await.unwrap(), tokio::task::yield_now().await);
    }
    let gone = [PosRange { lo: Pos(vec![0, 1]), hi: Pos(vec![0, 1]).successor() }];
    r.edited(0, &[PosRange { lo: Pos(vec![0, 5]), hi: None }]).unwrap(); // not read yet: nothing
    assert!(r.edits.is_empty());
    r.edited(0, &gone).unwrap();
    let edited = rows(&[1]);
    let edited = RecordBatch::try_new(edited.schema(), {
        let mut c = edited.columns().to_vec();
        c[0] = Arc::new(Int64Array::from(vec![7]));
        c
    })
    .unwrap();
    r.feed(Event::Rows { input: 0, batch: edited, file: FileId(102) }, &mut s).await.unwrap();
    r.round(&mut s).await.unwrap();
    r.finish(&mut s).await.unwrap();
    assert_eq!(ys(&s), [10, 70], "the call ran again over the edited row");
    assert_eq!(s.outs("Void").len(), 1, "the old call's row is voided");
    assert_eq!(w.0.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn a_failed_rank_ends_its_lease_instead_of_retrying_in_its_process() {
    let (w, mut s) = (Arc::new(Worker(Mutex::default(), Some(1), 1, false)), Sunk::default());
    let mut spec = spec(3, false);
    spec.kind = ChainKind::Group;
    let mut r = Range::new(spec, w.clone(), Start::default());
    r.feed(Event::Rows { input: 0, batch: rows(&[1]), file: FileId(101) }, &mut s).await.unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    let e = loop {
        assert!(Instant::now() < end, "the rank's death is seen");
        match r.replies(&mut s, None).await {
            Ok(_) => tokio::task::yield_now().await,
            Err(e) => break e,
        }
    };
    assert!(matches!(e, Error::Transient(_)), "{e}");
    assert_eq!(w.0.lock().unwrap().len(), 1, "no second attempt in this lease");
}
#[tokio::test]
async fn range_driver_closes_links_and_restarts_after_one() {
    let w = Arc::new(Worker(Mutex::default(), Some(6), 1, false));
    let s =
        run(&w, Start { call_key: Key([1; 16]), block: 7, ..Start::default() }, 1, (1, HOLD, false)).await;
    let links = s.links();
    // Row 6 died in link 2, which restarted after link 1; links close at checkpoints and the end.
    let shape: Vec<_> = links.iter().map(|l| (l.k, l.rows.len())).collect();
    assert_eq!(shape, [(0, 2), (1, 2), (2, 2), (3, 0)]);
    assert_eq!(s.outs("Void"), ["Void(FileId(5), [0])"], "the open link's first yield is voided");
    let pos: Vec<_> =
        s.0.iter().map(|b| Pos::from_arrow(b["_pos"].as_list()).unwrap()[0].0.clone()).collect();
    assert_eq!(pos[3..], [[7, 1, 1], [7, 2, 0], [7, 2, 0], [7, 2, 1]].map(Vec::from), "link 2 again");
    assert_eq!(w.0.lock().unwrap()[1].args.column(1).as_binary::<i64>().value(0), 4i64.to_le_bytes());
    // A later run from link 0 over the same rows hits every stored link (the first one too)
    // without a call; with `refresh` it recomputes link 0 to the same state, then the rest hit.
    // Fed in one batch, each stored link reads only the rows up to its spans; a link whose rows
    // passed the hold still checks the next one.
    let one = pass::size(&Event::Rows { input: 0, batch: rows(&[1]), file: FileId(0) });
    for (refresh, chunk, hold) in
        [(false, 1, HOLD), (true, 1, HOLD), (false, 6, HOLD), (true, 1, one * 3 / 2)]
    {
        let (w, from_0) = (
            Arc::new(Worker::default()),
            Start { call_key: Key([1; 16]), block: 7, from: 0, links: links.clone() },
        );
        let again = run(&w, from_0, 1, (chunk, hold, refresh)).await;
        assert_eq!((again.links().len(), w.0.lock().unwrap().len()), (refresh as usize, refresh as usize));
        assert_eq!(again.outs("Void").len(), refresh as usize * 2, "stored link 0's rows go only on refresh");
        assert!(again.outs("Chain")[0].contains("Returned"));
    }
}
#[tokio::test]
async fn link_part_depends_on_everything_read() {
    let s = run(&Arc::new(Worker::default()), Start::default(), 0, (1, HOLD, false)).await;
    assert_eq!(s.outs("Read"), (101..=106).map(|f| format!("Read([FileId({f})])")).collect::<Vec<_>>());
}
#[tokio::test]
async fn retry_policy_by_split() {
    // A stream out of memory twice in one link fails: closed links stay, the open tail goes.
    let w = Arc::new(Worker(Mutex::default(), Some(3), 9, false));
    let s = run(&w, Start::default(), 3, (1, HOLD, false)).await;
    assert_eq!((s.links().len(), w.0.lock().unwrap().len(), s.outs("Error").len()), (1, 2, 1));
    assert!(s.outs("Chain")[0].contains("Failed"));
}
#[tokio::test]
async fn actor_route_calls_retry_per_the_ops_retries() {
    for (fails, retries, ok) in [(2, 3, true), (2, 2, false)] {
        let mut op = OpSpec::new("A", Key([4; 16]), "test", "A");
        op.exec.retries = retries;
        let (host, sink) = (Arc::new(Worker(Mutex::default(), None, fails, false)), &mut Sunk::default());
        let mut a =
            crate::actor::Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
        let ((asks, queue), (tx, reply)) = (mpsc::channel(1), tokio::sync::oneshot::channel());
        let call = ActorCall { seq: 0, method: "m".into(), body: one("x", Int64Array::from(vec![1])) };
        asks.send((call, tx)).await.unwrap();
        drop(asks);
        a.serve(queue, sink).await.unwrap();
        let (reply, want) = (format!("{:?}", reply.await.unwrap()), if ok { "Return" } else { "ValueError" });
        assert!(reply.contains(want), "{fails} raises, {retries} attempts: {reply}");
        assert_eq!(sink.links().len(), ok as usize, "a checkpoint reply is in before the reply resolves");
        assert_eq!(sink.2, [1].repeat(ok as usize), "committed with the call's log row before replying");
        assert!(sink.0.iter().all(|b| b.column_by_name("_id").is_some()), "log rows have an _id");
    }
}
/// An actor that answers its first call only.
struct Stuck(Worker);
impl Host for Stuck {
    fn call(&self, c: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(c)
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let stats = || Ok(Some(Msg::Stats(CallStats { worker_s: 0.0, gpu_seconds: 0.0 })));
        let first = |m| matches!(m, Msg::ActorCall(ActorCall { seq: 0, .. }));
        Box::pin(std::future::ready(fake(
            vec![],
            move |m| if first(m) { vec![ret(0, 1), stats()] } else { vec![] },
        )))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(h)
    }
    fn rescan(&self, t: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        self.0.rescan(t)
    }
}
#[tokio::test]
async fn an_actor_publishes_its_log_rows_at_the_commit_interval_while_idle_or_in_a_call() {
    for in_call in [false, true] {
        let op = OpSpec::new("A", Key([4; 16]), "test", "A");
        let (host, sink) = (Arc::new(Stuck(Worker::default())), &mut Sunk::default());
        let due = sink.4.clone();
        let init = one("k", Int64Array::from(vec![1]));
        let mut a = crate::actor::Actor::new(op, init, false, host, Start::default());
        let ((asks, queue), (tx, reply)) = (mpsc::channel(2), tokio::sync::oneshot::channel());
        let call = |seq| ActorCall { seq, method: "m".into(), body: one("x", Int64Array::from(vec![1])) };
        asks.send((call(0), tx)).await.unwrap();
        if in_call {
            asks.send((call(1), tokio::sync::oneshot::channel().0)).await.unwrap(); // never answered
        }
        let serve = a.serve(queue, sink);
        let flushed = async {
            reply.await.unwrap();
            due.0.notify_one();
            tokio::time::timeout(Duration::from_secs(5), due.1.notified()).await.is_ok()
        };
        let flushed = tokio::select! {
            served = serve => served.is_ok() && false,
            flushed = flushed => flushed,
        };
        drop(asks);
        assert!(flushed && sink.3 == [1], "the answered call's log row flushes (in a call: {in_call})");
    }
}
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
    assert!(s.outs("Chain")[0].contains("Returned"));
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
    assert!(s.outs("Chain")[0].contains("Returned"));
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
        assert!(s.outs("Chain")[0].contains("Returned"));
        seen.push((s.links()[0].input_digest, w.1.load(std::sync::atomic::Ordering::SeqCst)));
    }
    assert_eq!(seen[0].0, seen[1].0, "the same input digest");
    assert_eq!((seen[0].1, seen[1].1), (0, 1), "rows past the hold come from one store read");
}

#[test]
fn workers_read_column_values_and_table_records() {
    let rows = RecordBatch::try_from_iter([
        ("_id", Arc::new(arrow_array::StringArray::from(vec!["a"])) as ArrayRef),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![1, 0])])) as ArrayRef),
        ("x", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        ("_rowaddr", Arc::new(arrow_array::UInt64Array::from(vec![0])) as ArrayRef),
    ])
    .unwrap();
    let stream = |columns: &[&str]| Stream {
        param: "xs".into(),
        table: "t".into(),
        id: TableId(1),
        columns: columns.iter().map(|c| c.to_string()).collect(),
    };
    let names = |b: RecordBatch| b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
    let values = stream(&["x"]).worker_rows(rows.clone()).unwrap();
    assert_eq!(
        (names(values.clone()), values.column(0).as_primitive::<Int64Type>().value(0)),
        (vec!["value".into()], 7)
    );
    assert_eq!(
        names(stream(&[]).worker_rows(rows).unwrap()),
        ["_id", "x"],
        "records keep _id and user columns"
    );
}
