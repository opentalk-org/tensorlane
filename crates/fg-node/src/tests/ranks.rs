use super::*;
use crate::actor::Actor;
use crate::chain::Start;
use crate::range::tests::{Sunk, one, ret};
use arrow_array::Int64Array;
use fg_logic::ir::OpSpec;
use fg_model::ids::Key;
use fg_model::wire::{ActorCall, CallStats};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;
use tokio::sync::{Notify, oneshot};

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
            let stats = Msg::Stats(CallStats { worker_s: 0.0, gpu_seconds: 0.0 });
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

fn group(n: i64) -> (Ranks, Arc<AtomicUsize>, Vec<Arc<Notify>>) {
    let (inits, dies): (_, Vec<_>) =
        (Arc::new(AtomicUsize::new(0)), (0..n).map(|_| Arc::new(Notify::new())).collect());
    let procs = (0..n).map(|rank| {
        Arc::new(Proc { rank, inits: inits.clone(), die: dies[rank as usize].clone() }) as Arc<dyn Host>
    });
    (Ranks(procs.collect()), inits, dies)
}

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f).await.expect("within 10 s")
}

#[tokio::test]
async fn a_multi_rank_actor_runs_each_call_on_every_rank_and_rank_zero_replies() {
    let (ranks, inits, dies) = group(3);
    let init = Init {
        instance: Key([1; 16]),
        entry: "m:C".into(),
        seed: 0,
        body: one("k", Int64Array::from(vec![1])),
    };
    let stream = ranks.actor(init).await.unwrap();
    assert_eq!(inits.load(SeqCst), 3, "every rank inits");
    stream
        .send(Msg::ActorCall(ActorCall {
            seq: 0,
            method: "m".into(),
            body: one("x", Int64Array::from(vec![1])),
        }))
        .await
        .unwrap();
    let Some(Msg::Return(r)) = within(stream.recv()).await.unwrap() else { panic!("a return") };
    assert_eq!(r.body.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 0, "rank 0 replies");
    assert!(matches!(within(stream.recv()).await, Ok(Some(Msg::Stats(_)))));
    dies[2].notify_one();
    within(stream.broken()).await;
    assert!(within(stream.recv()).await.is_err(), "a dead rank breaks the group");
}

#[tokio::test]
async fn an_idle_multi_rank_actor_restarts_every_rank_when_one_dies() {
    let (ranks, inits, dies) = group(2);
    let op = OpSpec::new("C", Key([4; 16]), "test", "C");
    let mut actor =
        Actor::new(op, one("k", Int64Array::from(vec![1])), false, Arc::new(ranks), Start::default());
    let (asks, queue) = mpsc::channel(4);
    let serve = tokio::spawn(async move { actor.serve(queue, &mut Sunk::default()).await });
    let (tx, rx) = oneshot::channel();
    asks.send((ActorCall { seq: 0, method: "m".into(), body: one("x", Int64Array::from(vec![1])) }, tx))
        .await
        .unwrap();
    assert!(matches!(within(rx).await, Ok(Msg::Return(_))), "answered");
    dies[0].notify_one();
    within(async {
        while inits.load(SeqCst) < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    drop(asks);
    within(serve).await.unwrap().unwrap();
}
