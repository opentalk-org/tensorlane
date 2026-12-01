use super::*;
use crate::range::tests::{Sunk, Worker, ckpt, fake, one, ret};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_array::{ArrayRef, Int64Array};
use fg_model::ids::{Key, TableId};
use fg_model::wire::Return;
use fg_model::wire::{Call, CallStats};
use futures::future::BoxFuture;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::mpsc;
fn reply(x: i64) -> RecordBatch {
    RecordBatch::try_from_iter([("value", Arc::new(Int64Array::from(vec![x])) as ArrayRef)]).unwrap()
}
#[test]
fn actor_limits_and_idle_rules() {
    let mut s = Session::new(true);
    assert!(s.idle_stop(), "no calls since the last checkpoint");
    let big = BYTES + 1;
    assert!(s.admit(big), "one oversized call proceeds alone");
    let _first = s.send("step", 10, 1);
    assert!(!s.admit(big) && s.admit(10));
    let rest: Vec<_> = (1..CALLS).map(|_| s.send("step", 10, 1)).collect();
    assert!(!s.admit(1), "at most 64 unanswered calls");
    s.answered(Ok(reply(1)));
    assert!(s.admit(1) && !s.idle_stop(), "a call answered after the checkpoint keeps the process");
    for _ in &rest[1..] {
        s.answered(Ok(reply(2)));
    }
    s.answered(Ok(reply(3)));
    s.checkpointed("h".repeat(64));
    assert!(s.idle_stop(), "right after a checkpoint reply");
    assert_eq!(s.stop(), Ok(()));
    s.send("step", 1, 1);
    s.answered(Ok(reply(4)));
    assert_eq!(s.stop(), Err(vec![(CALLS as u64, "step".to_owned())]), "names the unsaved calls");
}
#[tokio::test]
async fn crash_fails_in_flight_calls_and_restarts_from_the_last_link() {
    for resume in [true, false] {
        let mut s = Session::new(resume);
        let (a, b, c) = (s.send("m", 1, 1), s.send("m", 1, 1), s.send("m", 1, 1));
        s.answered(Ok(reply(1)));
        s.checkpointed("c".repeat(64));
        s.answered(Ok(reply(2)));
        let restart = s.crashed();
        assert!(matches!(c.await.unwrap(), Err(Error::Failed(_))), "in flight raises at once");
        assert_eq!((a.await.unwrap().is_ok(), b.await.unwrap().is_ok()), (true, true));
        let state = resume.then(|| "c".repeat(64));
        assert_eq!(restart, Restart { generation: 1, resume: state });
        let later = s.send("m", 1, 1);
        assert_eq!(s.seq(), 4, "seq continues after the crash");
        s.answered(Ok(reply(5)));
        assert!(later.await.unwrap().is_ok(), "no later call raises for the crash");
        let cancelled = s.send("m", 1, 1);
        s.cancel();
        assert!(cancelled.await.unwrap().unwrap_err().to_string().contains("cancelled"));
    }
}
fn stats() -> Result<Option<Msg>> {
    Ok(Some(Msg::Stats(CallStats { worker_s: 0.0, gpu_seconds: 0.0, blob_s: 0.0 })))
}
/// An actor whose calls raise `.1` times; its worker runs each up to `.2` attempts, each raised
/// one ending with `Stats` alone, the last with `Error`.
struct Flaky(Worker, u32, u32);
impl Host for Flaky {
    fn call(&self, c: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(c)
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let (fails, retries) = (self.1, self.2);
        let raised = || {
            let (type_name, message, traceback) = ("ValueError".into(), "flaky".into(), String::new());
            Ok(Some(Msg::Error { type_name, message, traceback }))
        };
        Box::pin(std::future::ready(fake(vec![], move |_| match fails < retries {
            true => (0..fails).map(|_| stats()).chain([ret(0, 1), ckpt(0, 7), stats()]).collect(),
            false => (1..retries).map(|_| stats()).chain([raised()]).collect(),
        })))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(h)
    }
    fn rescan(&self, t: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        self.0.rescan(t)
    }
}
#[tokio::test]
async fn actor_route_calls_retry_per_the_ops_retries() {
    for (fails, retries, ok) in [(2, 3, true), (2, 2, false)] {
        let mut op = OpSpec::new("A", Key([4; 16]), "test", "A");
        op.exec.retries = retries;
        let (host, sink) = (Arc::new(Flaky(Worker::default(), fails, retries)), &mut Sunk::default());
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
        let calls = sink.1.iter().filter_map(|o| if let Out::Calls(b) = o { Some(b.clone()) } else { None });
        let attempt = |b: RecordBatch| b["attempt"].as_primitive::<UInt32Type>().values().to_vec();
        let attempts: Vec<u32> = calls.flat_map(attempt).collect();
        assert_eq!(attempts, [(fails + 1).min(retries)], "its fg.calls row counts the worker's attempts");
    }
}
#[tokio::test]
async fn calls_go_to_the_worker_before_the_oldest_is_answered() {
    let op = OpSpec::new("A", Key([4; 16]), "test", "A");
    let (host, sink) = (Arc::new(Stuck::default()), &mut Sunk::default());
    let sent = host.1.clone();
    let mut a =
        crate::actor::Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
    let (asks, queue) = mpsc::channel(3);
    for seq in 0..3 {
        let call = ActorCall { seq, method: "m".into(), body: one("x", Int64Array::from(vec![1])) };
        asks.send((call, tokio::sync::oneshot::channel().0)).await.unwrap();
    }
    let served = tokio::time::timeout(Duration::from_millis(500), a.serve(queue, sink)).await;
    assert!(served.is_err(), "call 1 is never answered");
    assert_eq!(*sent.lock().unwrap(), [0, 1, 2], "every call in the queue went to the worker at once");
    drop(asks);
}
/// An actor that answers its first call only; the seqs of the calls it got.
#[derive(Default)]
struct Stuck(Worker, Arc<Mutex<Vec<u64>>>);
impl Host for Stuck {
    fn call(&self, c: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(c)
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let sent = self.1.clone();
        Box::pin(std::future::ready(fake(vec![], move |m| {
            let Msg::ActorCall(c) = m else { return vec![] };
            sent.lock().unwrap().push(c.seq);
            if c.seq == 0 { vec![ret(0, 1), stats()] } else { vec![] }
        })))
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
        let (host, sink) = (Arc::new(Stuck::default()), &mut Sunk::default());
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
/// An actor that answers every call, with no checkpoint.
struct Answers(Worker);
impl Host for Answers {
    fn call(&self, c: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(c)
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        Box::pin(std::future::ready(fake(vec![], move |m| match m {
            Msg::ActorCall(_) => vec![ret(0, 1), stats()],
            _ => vec![],
        })))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(h)
    }
    fn rescan(&self, t: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        self.0.rescan(t)
    }
}
#[tokio::test]
async fn the_log_rows_of_a_round_are_one_fragment() {
    let op = OpSpec::new("A", Key([4; 16]), "test", "A");
    let (host, sink) = (Arc::new(Answers(Worker::default())), &mut Sunk::default());
    let mut a =
        crate::actor::Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
    let (asks, queue) = mpsc::channel(3);
    for seq in 0..3 {
        let call = ActorCall { seq, method: "m".into(), body: one("x", Int64Array::from(vec![1])) };
        asks.send((call, tokio::sync::oneshot::channel().0)).await.unwrap();
    }
    drop(asks);
    a.serve(queue, sink).await.unwrap();
    assert_eq!(sink.0.iter().map(|b| b.num_rows()).collect::<Vec<_>>(), [3], "one batch of three log rows");
}
/// An actor that answers each `ActorCall` with one `Return` of `value = 10 + i` per row, then
/// `Stats`; the row counts of the calls it got.
#[derive(Default)]
struct Rows(Worker, Arc<Mutex<Vec<usize>>>);
impl Host for Rows {
    fn call(&self, c: Call) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        self.0.call(c)
    }
    fn actor(&self, _: Init) -> BoxFuture<'_, Result<Box<dyn Reply>>> {
        let got = self.1.clone();
        Box::pin(std::future::ready(fake(vec![], move |m| {
            let Msg::ActorCall(c) = m else { return vec![] };
            got.lock().unwrap().push(c.body.num_rows());
            let body =
                one("value", Int64Array::from_iter_values((0..c.body.num_rows() as i64).map(|i| 10 + i)));
            vec![Ok(Some(Msg::Return(Return { row: 0, read: vec![0], body }))), stats()]
        })))
    }
    fn blob<'a>(&'a self, h: &'a str) -> BoxFuture<'a, Result<Vec<u8>>> {
        self.0.blob(h)
    }
    fn rescan(&self, t: TableId) -> futures::stream::BoxStream<'static, Result<Msg>> {
        self.0.rescan(t)
    }
}
#[tokio::test]
async fn a_batch_of_calls_is_one_worker_message_one_calls_record_and_a_log_row_per_call() {
    let op = OpSpec::new("A", Key([4; 16]), "test", "A");
    let (host, sink) = (Arc::new(Rows::default()), &mut Sunk::default());
    let got = host.1.clone();
    let mut a =
        crate::actor::Actor::new(op, one("k", Int64Array::from(vec![1])), false, host, Start::default());
    let ((asks, queue), (tx, reply)) = (mpsc::channel(1), tokio::sync::oneshot::channel());
    let call = ActorCall { seq: 0, method: "m".into(), body: one("x", Int64Array::from(vec![1, 2, 3])) };
    asks.send((call, tx)).await.unwrap();
    drop(asks);
    a.serve(queue, sink).await.unwrap();
    assert_eq!(*got.lock().unwrap(), [3], "three calls reach the worker as one message");
    let Msg::Return(r) = reply.await.unwrap() else { panic!("a batch is answered by one Return") };
    assert_eq!(r.body["value"].as_primitive::<arrow_array::types::Int64Type>().values(), &[10, 11, 12]);
    let seqs: Vec<i64> = sink
        .0
        .iter()
        .flat_map(|b| b["seq"].as_primitive::<arrow_array::types::Int64Type>().values().to_vec())
        .collect();
    assert_eq!(seqs, [0, 1, 2], "one log row per call, in order");
    let calls: Vec<_> =
        sink.1.iter().filter_map(|o| if let Out::Calls(b) = o { Some(b.num_rows()) } else { None }).collect();
    assert_eq!(calls, [1], "one fg.calls record for the batch");
    assert_eq!(a.session.seq(), 3, "the next call is seq 3");
}
