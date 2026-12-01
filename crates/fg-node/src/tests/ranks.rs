use super::*;
use crate::actor::Actor;
use crate::chain::Start;
use crate::range::tests::{Sunk, Worker, one, ret, rows, spec};
use arrow_array::Int64Array;
use fg_logic::ir::OpSpec;
use fg_model::ids::Key;
use fg_model::record::ChainKind;
use fg_model::wire::{ActorCall, CallStats};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, oneshot};

/// One rank's process: it counts its inits, answers each actor call with its rank, and dies
/// when `die` is notified (its open stream breaks, as a killed process's does).
struct Proc {
    rank: i64,
    inits: Arc<AtomicUsize>,
    die: Arc<Notify>,
}
struct Stream(i64, Arc<Notify>, tokio::sync::Mutex<mpsc::UnboundedReceiver<Result<Option<Msg>>>>, Mutex<Tx>);
type Tx = mpsc::UnboundedSender<Result<Option<Msg>>>;
impl Reply for Stream {
    fn send(&self, m: Msg) -> BoxFuture<'_, Result<()>> {
        if let Msg::ActorCall(_) = m {
            let stats = Msg::Stats(CallStats { worker_s: 0.0, gpu_seconds: 0.0, blob_s: 0.0 });
            let tx = self.3.lock().unwrap();
            drop((tx.send(ret(0, self.0)), tx.send(Ok(Some(stats)))));
        }
        Box::pin(std::future::ready(Ok(())))
    }
    fn recv(&self) -> BoxFuture<'_, Result<Option<Msg>>> {
        Box::pin(async {
            tokio::select! {
                m = async { self.2.lock().await.recv().await } => m.unwrap_or(Ok(None)),
                () = self.1.notified() => Err(Error::Transient("the worker is lost".into())),
            }
        })
    }
}
impl Host for Proc {
    fn call(&self, _: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        Box::pin(std::future::ready(Err(Error::Invalid("an actor's ranks take no row calls".into()))))
    }
    fn blob<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        Box::pin(std::future::ready(Ok(vec![])))
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.inits.fetch_add(1, SeqCst);
        let (tx, rx) = mpsc::unbounded_channel();
        let s = Stream(self.rank, self.die.clone(), rx.into(), Mutex::new(tx));
        Box::pin(std::future::ready(Ok(Box::new(s) as Box<dyn Reply>)))
    }
}

fn rank(rank: i64) -> (Arc<dyn Host>, Arc<AtomicUsize>, Arc<Notify>) {
    let (inits, die) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
    let proc = Arc::new(Proc { rank, inits: inits.clone(), die: die.clone() });
    (Arc::new(Once(proc, Default::default())), inits, die)
}

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f).await.expect("within 10 s")
}

#[tokio::test]
async fn a_dead_rank_fails_its_lease_so_the_group_is_relet_even_when_idle() {
    let (host, inits, die) = rank(1);
    let op = OpSpec::new("C", Key([4; 16]), "test", "C");
    let mut actor = Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
    let (asks, queue) = mpsc::channel(4);
    let serve = tokio::spawn(async move { actor.serve(queue, &mut Sunk::default()).await });
    let (tx, rx) = oneshot::channel();
    asks.send((ActorCall { seq: 0, method: "m".into(), body: one("x", Int64Array::from(vec![1])) }, tx))
        .await
        .unwrap();
    assert!(matches!(within(rx).await, Ok(Msg::Return(_))), "answered");
    die.notify_one();
    let ended = within(serve).await.unwrap();
    assert!(matches!(ended, Err(Error::Transient(_))), "the lease fails: {ended:?}");
    assert_eq!(inits.load(SeqCst), 1, "a rank's process never restarts in its lease");
}

#[tokio::test]
async fn a_rank_above_zero_runs_each_call_and_logs_nothing() {
    let (host, inits, _die) = rank(1);
    let op = OpSpec::new("C", Key([4; 16]), "test", "C");
    let mut actor = Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
    let (asks, queue) = mpsc::channel(4);
    let serve = tokio::spawn(async move {
        let mut sunk = Sunk::default();
        let served = actor.serve(queue, &mut Quiet(&mut sunk)).await;
        served.map(|()| sunk)
    });
    let (tx, rx) = oneshot::channel();
    asks.send((ActorCall { seq: 0, method: "m".into(), body: one("x", Int64Array::from(vec![1])) }, tx))
        .await
        .unwrap();
    let Ok(Msg::Return(r)) = within(rx).await else { panic!("a return") };
    assert_eq!(r.body.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1, "rank 1 ran it");
    drop(asks);
    let sunk = within(serve).await.unwrap().unwrap();
    assert!(sunk.0.is_empty() && sunk.1.is_empty(), "rank 0 alone logs");
    assert_eq!(inits.load(SeqCst), 1);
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
    r.feed(crate::chain::Event::Rows { input: 0, batch: rows(&[1]), file: FileId(101) }, &mut s)
        .await
        .unwrap();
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
