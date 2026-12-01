use super::*;
use crate::chain::Stream;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int64Array, LargeBinaryArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_logic::ir::OpSpec;
use fg_model::ids::{FileId, Key, Pos, PosRange, TableId};
use fg_model::record::ChainKind;
use fg_model::wire::{CallStats, Checkpoint, Init, Mark, Pass, Return, Yield};
use fg_model::{formats::Loc, part::LinkRecord};
use futures::future::BoxFuture;
use std::{sync::Mutex, time::Duration, time::Instant};

pub(crate) fn one(name: &str, a: impl Array + 'static) -> RecordBatch {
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
pub(crate) fn fake(first: Vec<Replies>, answer: impl FnMut(Msg) -> Vec<Replies> + Send + 'static) -> Ret {
    let (tx, rx) = mpsc::unbounded_channel();
    first.into_iter().for_each(|r| drop(tx.send(r)));
    Ok(Box::new(Fake(Mutex::new((Box::new(answer), tx)), rx.into())))
}
pub(crate) fn ret(read: u64, v: i64) -> Replies {
    Ok(Some(Msg::Return(Return { row: 0, read: vec![read], body: one("value", Int64Array::from(vec![v])) })))
}
pub(crate) fn ckpt(read: u64, n: i64) -> Replies {
    let body = one("state", LargeBinaryArray::from_vec(vec![&n.to_le_bytes()[..]]));
    Ok(Some(Msg::Checkpoint(Checkpoint { row: 0, read: vec![read], body })))
}
/// The calls made; the first `.2` calls die at row `.1`, or raise when they are actor calls; with
/// `.3` a call reads its stream twice.
#[derive(Default)]
pub(crate) struct Worker(
    pub(crate) Mutex<Vec<Call>>,
    pub(crate) Option<i64>,
    pub(crate) usize,
    pub(crate) bool,
);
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
                (true, false) => out.push(ret(read + 1, n)), // the end read too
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
pub(crate) fn rows(xs: &[i64]) -> RecordBatch {
    let h = FixedSizeBinaryArray::try_from_iter(xs.iter().map(|&x| [x as u8; 16])).unwrap();
    let pos = Pos::to_arrow(&xs.iter().map(|&x| Pos(vec![0, x])).collect::<Vec<_>>());
    let cols = [Arc::new(Int64Array::from(xs.to_vec())) as ArrayRef, Arc::new(pos), Arc::new(h)];
    RecordBatch::try_from_iter(["x", "_pos", "__fg_h"].into_iter().zip(cols)).unwrap()
}
#[derive(Default)]
/// Rows written, records put, per commit the rows of the last link, and the rows written at
/// each interval flush (an interval falls due when `.4.0` is notified; `.4.1` tells a flush).
pub(crate) struct Sunk(
    pub(crate) Vec<RecordBatch>,
    pub(crate) Vec<Out>,
    pub(crate) Vec<usize>,
    pub(crate) Vec<usize>,
    pub(crate) Arc<(tokio::sync::Notify, tokio::sync::Notify)>,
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
    pub(crate) fn links(&self) -> Vec<LinkRecord> {
        self.1.iter().filter_map(|o| if let Out::Link(l) = o { Some(l.clone()) } else { None }).collect()
    }
    pub(crate) fn outs(&self, kind: &str) -> Vec<String> {
        self.1.iter().map(|o| format!("{o:?}")).filter(|o| o.starts_with(kind)).collect()
    }
}
pub(crate) fn spec(retries: u32, refresh: bool) -> Spec {
    let op = OpSpec::new("count", Key([3; 16]), "test", "count");
    let args = one("k", Int64Array::from(vec![1]));
    let streams = vec![Stream { param: "xs".into(), table: "t".into(), id: TableId(1), columns: vec![] }];
    let (kind, value) = (ChainKind::Stream, None);
    Spec { op, kind, streams, args, read_version: 1, value, key: "id".into(), retries, refresh }
}
/// A reduce: reads every row and reports it only when it returns; counts its store reads.
#[derive(Default)]
pub(crate) struct Reduce(pub(crate) Worker, pub(crate) std::sync::atomic::AtomicUsize);
impl Host for Reduce {
    fn call(&self, _: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let end = |m| matches!(m, Msg::Input(i) if i.end);
        let pass = Ok(Some(Msg::Pass(Pass { param: "xs".into() })));
        Box::pin(std::future::ready(fake(
            vec![pass],
            move |m| if end(m) { vec![ret(7, 21)] } else { vec![] },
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
pub(crate) async fn run(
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
        r.replies(&mut s, None).await.unwrap();
        tokio::task::yield_now().await;
    }
    let gone = [PosRange { lo: Pos(vec![0, 1]), hi: Pos(vec![0, 1]).successor() }];
    r.edited(0, &[PosRange { lo: Pos(vec![0, 5]), hi: None }]).unwrap(); // not read yet: nothing
    assert!(r.edits.is_empty());
    r.edited(0, &gone).unwrap();
    // The edit's row comes in its own column order (`__fg_h, _pos, x`), as an update's does.
    let one = rows(&[1]);
    let edited = [("__fg_h", one.column(2).clone()), ("_pos", one.column(1).clone())];
    let edited = RecordBatch::try_from_iter(
        edited.into_iter().chain([("x", Arc::new(Int64Array::from(vec![7])) as ArrayRef)]),
    );
    let edited = edited.unwrap();
    r.feed(Event::Rows { input: 0, batch: edited, file: FileId(102) }, &mut s).await.unwrap();
    r.round(&mut s).await.unwrap();
    r.finish(&mut s).await.unwrap();
    let ys: Vec<i64> = s.0.iter().map(|b| b["y"].as_primitive::<Int64Type>().value(0)).collect();
    assert_eq!(ys, [10, 70], "the call ran again over the edited row");
    assert_eq!(s.outs("Void").len(), 1, "the old call's row is voided");
    assert_eq!(w.0.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn a_failed_rank_ends_its_lease_instead_of_retrying_in_its_process() {
    for kind in [ChainKind::Group, ChainKind::Loop] {
        failed_member_ends_its_lease(kind).await; // a loop's members restart together too
    }
}
async fn failed_member_ends_its_lease(kind: ChainKind) {
    let (w, mut s) = (Arc::new(Worker(Mutex::default(), Some(1), 1, false)), Sunk::default());
    let mut spec = spec(3, false);
    spec.kind = kind;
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
/// Two yields, then a checkpoint, per row read.
struct Twice;
impl Host for Twice {
    fn call(&self, _: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let (pass, mut read) = (Ok(Some(Msg::Pass(Pass { param: "xs".into() }))), 0);
        Box::pin(std::future::ready(fake(vec![pass], move |m| {
            let Msg::Input(i) = m else { return vec![] };
            let mut out = vec![];
            for &x in i.body.column_by_name("x").map_or(&[][..], |c| c.as_primitive::<Int64Type>().values()) {
                read += 1;
                for y in [10 * x, 20 * x] {
                    let body = one("y", Int64Array::from(vec![y]));
                    out.push(Ok(Some(Msg::Yield(Yield { row: 0, read: vec![read], body }))));
                }
                out.push(ckpt(read, x));
            }
            out.extend(i.end.then(|| ret(read + 1, 0)));
            out
        })))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(std::future::ready(Ok(u64::from_str_radix(h, 16).unwrap().to_le_bytes().to_vec())))
    }
}
#[tokio::test]
async fn several_yields_before_each_checkpoint_close_one_link_per_checkpoint() {
    let (mut r, mut s) = (Range::new(spec(0, false), Arc::new(Twice), Start::default()), Sunk::default());
    for x in [1, 2, 3] {
        r.feed(Event::Rows { input: 0, batch: rows(&[x]), file: FileId(100 + x as u64) }, &mut s)
            .await
            .unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while s.links().len() < x as usize {
            assert!(Instant::now() < end, "row {x}'s checkpoint is seen");
            r.replies(&mut s, None).await.unwrap();
            tokio::task::yield_now().await;
        }
    }
    tokio::time::timeout(Duration::from_secs(5), r.finish(&mut s)).await.expect("it returns").unwrap();
    let shape: Vec<_> = s.links().iter().map(|l| (l.k, l.rows.len())).collect();
    assert_eq!(shape, [(0, 2), (1, 2), (2, 2), (3, 0)]);
    assert!(s.outs("Chain")[0].contains("Returned"));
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
    assert_eq!(s.outs("Calls").len(), 1, "fg.calls records the call once it ended");
    let pos: Vec<_> =
        s.0.iter().map(|b| Pos::from_arrow(b["_pos"].as_list()).unwrap()[0].0.clone()).collect();
    assert_eq!(pos[3..], [[7, 1, 1], [7, 2, 0], [7, 2, 0], [7, 2, 1]].map(Vec::from), "link 2 again");
    assert_eq!(w.0.lock().unwrap()[1].args.column(1).as_binary::<i64>().value(0), 4i64.to_le_bytes());
    // A later run from link 0 over the same rows hits every stored link (the first one too)
    // without a call; with `refresh` it recomputes link 0 to the same state, then link 1, which
    // hits at its checkpoint, and the rest hit without a call.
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
        // On refresh stored link 0's rows go, and so do link 1's recomputed ones (the stored link hits).
        assert_eq!(again.outs("Void").len(), refresh as usize * 4, "stored link 0's rows go only on refresh");
        assert!(again.outs("Chain")[0].contains("Returned"));
        assert_eq!(again.outs("Calls").len(), refresh as usize, "no call ran, so no fg.calls record");
    }
    // A run after the returning link (the coordinator's hit) calls nothing and voids nothing.
    let after = Start { call_key: Key([1; 16]), block: 7, from: 4, links: links[3..].to_vec() };
    let w = Arc::new(Worker::default());
    let again = run(&w, after, 1, (6, HOLD, false)).await;
    assert_eq!((again.links().len(), w.0.lock().unwrap().len(), again.outs("Void").len()), (0, 0, 0));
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
async fn recomputed_links_that_read_other_rows_run_in_one_call() {
    // Row 3 was deleted: link 1 starts again after link 0. Each recomputed link ends at the state
    // the next stored link starts from but reads other rows, so the next is compared, not hashed.
    let key = Start { call_key: Key([1; 16]), block: 7, ..Start::default() };
    let links = run(&Arc::new(Worker::default()), key.clone(), 0, (6, HOLD, false)).await.links();
    let (w, mut s) = (Arc::new(Worker::default()), Sunk::default());
    let mut r = Range::new(spec(0, false), w.clone(), Start { from: 1, links, ..key });
    r.feed(Event::Rows { input: 0, batch: rows(&[4, 5, 6]), file: FileId(106) }, &mut s).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), r.finish(&mut s)).await.expect("it returns").unwrap();
    assert_eq!(w.0.lock().unwrap().len(), 1, "one call, not one per recomputed link");
    let ys: Vec<i64> = s.0.iter().map(|b| b["y"].as_primitive::<Int64Type>().value(0)).collect();
    assert_eq!(ys, [40, 50, 60]);
}
#[tokio::test]
async fn rows_of_a_stream_the_call_has_not_opened_queue_without_blocking_the_lease() {
    // The call reads xs (input 1) first. Rows of ys (input 0) come before: they wait in the call,
    // and the feed goes on, so xs rows a driver of the same lease writes still arrive.
    let mut spec = spec(0, false);
    spec.streams.insert(0, Stream { param: "ys".into(), table: "m".into(), id: TableId(2), columns: vec![] });
    let (w, mut s) = (Arc::new(Worker::default()), Sunk::default());
    let mut r = Range::new(spec, w.clone(), Start::default());
    let ys = Event::Rows { input: 0, batch: rows(&[7]), file: FileId(300) };
    let quick = Duration::from_secs(5);
    tokio::time::timeout(quick, r.feed(ys, &mut s)).await.expect("ys rows never block").unwrap();
    r.feed(Event::Rows { input: 1, batch: rows(&[1]), file: FileId(101) }, &mut s).await.unwrap();
    let end = Instant::now() + quick;
    while s.0.is_empty() {
        assert!(Instant::now() < end, "xs row 1 not answered");
        r.replies(&mut s, None).await.unwrap();
        tokio::task::yield_now().await;
    }
    assert_eq!(s.0[0].column(0).as_primitive::<Int64Type>().value(0), 10);
}
#[tokio::test]
async fn a_bucket_whose_rows_all_left_restarts_and_voids_its_rows() {
    use crate::bucket::Buckets;
    let buckets =
        |w: &Arc<Worker>, starts| Buckets::new(spec(0, false), vec![w.clone()], Key([1; 16]), "x", 7, starts);
    let (w, mut first) = (Arc::new(Worker::default()), Sunk::default());
    let mut b = buckets(&w, vec![]);
    b.feed(Event::Rows { input: 0, batch: rows(&[1, 2]), file: FileId(101) }, &mut first).await.unwrap();
    b.feed(Event::End { input: 0 }, &mut first).await.unwrap();
    b.finish(&mut first).await.unwrap();
    let mut starts: BTreeMap<Key, Start> = BTreeMap::new();
    for l in first.links() {
        let s =
            starts.entry(l.call_key).or_insert(Start { call_key: l.call_key, block: 7, ..Start::default() });
        s.links.push(l);
    }
    assert_eq!((starts.len(), first.0.len()), (2, 2), "rows 1 and 2 in buckets of their own");
    let (w, mut emptied) = (Arc::new(Worker::default()), Sunk::default());
    let mut b = buckets(&w, starts.into_values().collect());
    b.feed(Event::End { input: 0 }, &mut emptied).await.unwrap(); // the input is empty now
    b.finish(&mut emptied).await.unwrap();
    assert_eq!(emptied.outs("Void").len(), 2, "each stored bucket voids its row");
}
