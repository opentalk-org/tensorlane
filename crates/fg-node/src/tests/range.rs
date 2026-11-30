use super::*;
use crate::chain::Stream;
use arrow_array::{Array, FixedSizeBinaryArray, Int64Array, LargeBinaryArray};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_logic::ir::OpSpec;
use fg_model::ids::{FileId, Pos, TableId};
use fg_model::record::ChainKind;
use fg_model::wire::{ActorCall, CallStats, Checkpoint, Init, Pass, Return, Yield};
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
/// The calls made; the first `.2` calls die at row `.1`, or raise when they are actor calls.
#[derive(Default)]
struct Worker(Mutex<Vec<Call>>, Option<i64>, usize);
impl Host for Worker {
    /// Each row read: `10x`, and a checkpoint of the count every 2 rows; at row `die` the
    /// process dies, which reads as out of memory.
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let state = |c: &ArrayRef| i64::from_le_bytes(c.as_binary::<i64>().value(0).try_into().unwrap());
        let (mut n, mut read) = (call.args.column_by_name("__fg_resume").map_or(0, state), 0);
        let mut calls = self.0.lock().unwrap();
        calls.push(call);
        let die = self.1.filter(|_| calls.len() <= self.2);
        let pass = vec![Ok(Some(Msg::Pass(Pass { param: "xs".into() })))];
        Box::pin(std::future::ready(fake(pass, move |m| {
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
            out.extend(i.end.then(|| ret(read, n)));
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
}
#[derive(Default)]
struct Sunk(Vec<RecordBatch>, Vec<Out>);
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
}
impl Sunk {
    fn links(&self) -> Vec<LinkRecord> {
        self.1.iter().filter_map(|o| if let Out::Link(l) = o { Some(l.clone()) } else { None }).collect()
    }
    fn outs(&self, kind: &str) -> Vec<String> {
        self.1.iter().map(|o| format!("{o:?}")).filter(|o| o.starts_with(kind)).collect()
    }
}
/// A stream call over rows `x` at `[0, x]` read from file `f<100 + x>`, fed `chunk` rows at a time.
async fn run(w: &Arc<Worker>, start: Start, retries: u32, chunk: usize) -> Sunk {
    let op = OpSpec::new("count", Key([3; 16]), "test", "count");
    let args = one("k", Int64Array::from(vec![1]));
    let streams = vec![Stream { param: "xs".into(), table: "t".into(), id: TableId(1), columns: vec![] }];
    let spec = Spec { op, kind: ChainKind::Stream, streams, args, read_version: 1, value: None, retries };
    let (mut r, mut s) = (Range::new(spec, w.clone(), start), Sunk::default());
    let y = |s: &Sunk| s.0.last().map(|b| b.column(0).as_primitive::<Int64Type>().value(0));
    for xs in [1, 2, 3, 4, 5, 6].chunks(chunk) {
        let x = *xs.last().unwrap();
        let h = FixedSizeBinaryArray::try_from_iter(xs.iter().map(|&x| [x as u8; 16])).unwrap();
        let pos = Pos::to_arrow(&xs.iter().map(|&x| Pos(vec![0, x])).collect::<Vec<_>>());
        let cols = [Arc::new(Int64Array::from(xs.to_vec())) as ArrayRef, Arc::new(pos), Arc::new(h)];
        let batch = RecordBatch::try_from_iter(["x", "_pos", "__fg_h"].into_iter().zip(cols)).unwrap();
        r.feed(Event::Rows { input: 0, batch, file: FileId(100 + x as u64) }, &mut s).await.unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while r.run.is_some() && (y(&s) != Some(10 * x) || (x % 2 == 0 && r.chain.i > 0)) {
            assert!(Instant::now() < end, "row {x} not answered");
            r.replies(&mut s, None).await.unwrap();
            tokio::task::yield_now().await;
        }
    }
    r.feed(Event::End { input: 0 }, &mut s).await.unwrap();
    r.finish(&mut s).await.unwrap();
    s
}
#[tokio::test]
async fn range_driver_closes_links_and_restarts_after_one() {
    let w = Arc::new(Worker(Mutex::default(), Some(6), 1));
    let s = run(&w, Start { call_key: Key([1; 16]), block: 7, ..Start::default() }, 1, 1).await;
    let links = s.links();
    // Row 6 died in link 2, which restarted after link 1; links close at checkpoints and the end.
    let shape: Vec<_> = links.iter().map(|l| (l.k, l.rows.len())).collect();
    assert_eq!(shape, [(0, 2), (1, 2), (2, 2), (3, 0)]);
    assert_eq!(s.outs("Void"), ["Void(FileId(5), [0])"], "the open link's first yield is voided");
    let pos: Vec<_> =
        s.0.iter().map(|b| Pos::from_arrow(b.column(1).as_list()).unwrap()[0].0.clone()).collect();
    assert_eq!(pos[3..], [[7, 1, 1], [7, 2, 0], [7, 2, 0], [7, 2, 1]].map(Vec::from), "link 2 again");
    assert_eq!(w.0.lock().unwrap()[1].args.column(1).as_binary::<i64>().value(0), 4i64.to_le_bytes());
    // A later run from link 1 recomputes it to the same state; links 2 and 3 then hit.
    let from_1 = Start { call_key: Key([1; 16]), block: 7, from: 1, links };
    let again = run(&Arc::new(Worker::default()), from_1, 1, 1).await;
    assert_eq!(again.links().iter().map(|l| l.k).collect::<Vec<_>>(), [1]);
    assert_eq!(again.outs("Void"), ["Void(FileId(3), [0])", "Void(FileId(4), [0])"], "stored link 1's rows");
    assert!(again.outs("Chain")[0].contains("Returned"));
}
#[tokio::test]
async fn link_part_depends_on_everything_read() {
    let s = run(&Arc::new(Worker::default()), Start::default(), 0, 1).await;
    assert_eq!(s.outs("Read"), (101..=106).map(|f| format!("Read([FileId({f})])")).collect::<Vec<_>>());
}
#[tokio::test]
async fn retry_policy_by_split() {
    // A stream out of memory twice in one link fails: closed links stay, the open tail goes.
    let w = Arc::new(Worker(Mutex::default(), Some(3), 9));
    let s = run(&w, Start::default(), 3, 1).await;
    assert_eq!((s.links().len(), w.0.lock().unwrap().len(), s.outs("Error").len()), (1, 2, 1));
    assert!(s.outs("Chain")[0].contains("Failed"));
}
#[tokio::test]
async fn actor_route_calls_retry_per_the_ops_retries() {
    for (fails, retries, ok) in [(2, 3, true), (2, 2, false)] {
        let mut op = OpSpec::new("A", Key([4; 16]), "test", "A");
        op.exec.retries = retries;
        let (host, sink) = (Arc::new(Worker(Mutex::default(), None, fails)), &mut Sunk::default());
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
    }
}
#[tokio::test]
async fn links_hold_the_rows_the_worker_consumed() {
    // All six rows go out at once; each checkpoint's link ends at the rows read before it.
    let s = run(&Arc::new(Worker::default()), Start::default(), 0, 6).await;
    let his: Vec<_> = s.links().iter().map(|l| l.reads.first().and_then(|r| r.hi.clone())).collect();
    assert_eq!(his[..3], [Some(Pos(vec![0, 2])), Some(Pos(vec![0, 4])), Some(Pos(vec![0, 6]))]);
}
