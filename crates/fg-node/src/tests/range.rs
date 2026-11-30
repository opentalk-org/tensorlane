use super::*;
use crate::chain::Stream;
use arrow_array::{Array, FixedSizeBinaryArray, Int64Array, LargeBinaryArray, RecordBatchOptions};
use arrow_array::{cast::AsArray, types::Int64Type};
use fg_logic::ir::OpSpec;
use fg_model::ids::{FileId, Pos, TableId};
use fg_model::record::ChainKind;
use fg_model::wire::{Checkpoint, Pass, Yield};
use futures::future::BoxFuture;
use std::{sync::Mutex, time::Duration, time::Instant};

fn one(name: &str, a: impl Array + 'static) -> RecordBatch {
    RecordBatch::try_from_iter([(name, Arc::new(a) as ArrayRef)]).unwrap()
}
type Replies = mpsc::UnboundedSender<Result<Option<Msg>>>;
/// A call that answers each row read with `10x` and a checkpoint of its count every 2 rows; at
/// row `die` its process dies, which reads as out of memory.
struct Fake(
    Mutex<(i64, Option<i64>, Replies)>,
    tokio::sync::Mutex<mpsc::UnboundedReceiver<Result<Option<Msg>>>>,
);
impl Reply for Fake {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        let ok: BoxFuture<'_, Result<()>> = Box::pin(std::future::ready(Ok(())));
        let (n, die, out) = &mut *self.0.lock().unwrap();
        let put = |m| drop(out.send(Ok(Some(m))));
        let Msg::Input(i) = m else { return ok };
        for &x in i.body.column_by_name("x").map_or(&[][..], |c| c.as_primitive::<Int64Type>().values()) {
            *n += 1;
            if Some(*n) == *die {
                drop(out.send(Err(Error::Oom("died".into()))));
                return ok;
            }
            put(Msg::Yield(Yield { row: 0, body: one("y", Int64Array::from(vec![10 * x])) }));
            if *n % 2 == 0 {
                let body = one("state", LargeBinaryArray::from_vec(vec![&n.to_le_bytes()[..]]));
                put(Msg::Checkpoint(Checkpoint { row: 0, body }));
            }
        }
        if i.end {
            drop(out.send(Ok(None)));
        }
        ok
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async { self.1.lock().await.recv().await.unwrap_or(Ok(None)) })
    }
}
/// The calls made; the first `.2` calls die at row `.1`.
#[derive(Default)]
struct Worker(Mutex<Vec<Call>>, Option<i64>, usize);
impl Host for Worker {
    fn call(&self, call: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let state = |c: &ArrayRef| i64::from_le_bytes(c.as_binary::<i64>().value(0).try_into().unwrap());
        let n = call.args.column_by_name("__fg_resume").map_or(0, state);
        let mut calls = self.0.lock().unwrap();
        calls.push(call);
        let (tx, rx) = mpsc::unbounded_channel();
        drop(tx.send(Ok(Some(Msg::Pass(Pass { param: "xs".into() })))));
        let fake = Fake(Mutex::new((n, self.1.filter(|_| calls.len() <= self.2), tx)), rx.into());
        Box::pin(std::future::ready(Ok(Box::new(fake) as Box<dyn Reply>)))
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
/// A stream call over rows `x` at `[0, x]` read from file `f<100 + x>`, fed one row at a time.
async fn run(w: &Arc<Worker>, start: Start, retries: u32) -> Sunk {
    let op = OpSpec::new("count", Key([3; 16]), "test", "count");
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let args = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
    let streams = vec![Stream { param: "xs".into(), table: "t".into(), id: TableId(1), columns: vec![] }];
    let spec = Spec { op, kind: ChainKind::Stream, streams, args, read_version: 1, value: None, retries };
    let (mut r, mut s) = (Range::new(spec, w.clone(), start), Sunk::default());
    let y = |s: &Sunk| s.0.last().map(|b| b.column(0).as_primitive::<Int64Type>().value(0));
    for x in 1..=6 {
        let h = Arc::new(FixedSizeBinaryArray::try_from_iter([[x as u8; 16]].iter()).unwrap());
        let cols =
            [Arc::new(Int64Array::from(vec![x])) as ArrayRef, Arc::new(Pos::to_arrow(&[Pos(vec![0, x])])), h];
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
    let s = run(&w, Start { call_key: Key([1; 16]), block: 7, ..Start::default() }, 1).await;
    let links = s.links();
    // Row 6 died in link 2, which restarted after link 1; links close at checkpoints and the end.
    assert_eq!(
        links.iter().map(|l| (l.k, l.rows.len())).collect::<Vec<_>>(),
        [(0, 2), (1, 2), (2, 2), (3, 0)]
    );
    assert_eq!(s.outs("Void"), ["Void(FileId(5), [0])"], "the open link's first yield is voided");
    let pos: Vec<_> =
        s.0.iter().map(|b| Pos::from_arrow(b.column(1).as_list()).unwrap()[0].0.clone()).collect();
    assert_eq!(
        pos[3..],
        [vec![7, 1, 1], vec![7, 2, 0], vec![7, 2, 0], vec![7, 2, 1]],
        "same block, link 2 again"
    );
    assert_eq!(w.0.lock().unwrap()[1].args.column(0).as_binary::<i64>().value(0), 4i64.to_le_bytes());
    // A later run from link 1 recomputes it to the same state; links 2 and 3 then hit.
    let again =
        run(&Arc::new(Worker::default()), Start { call_key: Key([1; 16]), block: 7, from: 1, links }, 1)
            .await;
    assert_eq!(again.links().iter().map(|l| l.k).collect::<Vec<_>>(), [1]);
    assert_eq!(again.outs("Void"), ["Void(FileId(3), [0])", "Void(FileId(4), [0])"], "stored link 1's rows");
    assert!(again.outs("Chain")[0].contains("Returned"));
}
#[tokio::test]
async fn link_part_depends_on_everything_read() {
    let s = run(&Arc::new(Worker::default()), Start::default(), 0).await;
    assert_eq!(s.outs("Read"), (101..=106).map(|f| format!("Read([FileId({f})])")).collect::<Vec<_>>());
}
#[tokio::test]
async fn retry_policy_by_split() {
    // A stream out of memory twice in one link fails: closed links stay, the open tail goes.
    let w = Arc::new(Worker(Mutex::default(), Some(3), 9));
    let s = run(&w, Start::default(), 3).await;
    assert_eq!((s.links().len(), w.0.lock().unwrap().len(), s.outs("Error").len()), (1, 2, 1));
    assert!(s.outs("Chain")[0].contains("Failed"));
}
