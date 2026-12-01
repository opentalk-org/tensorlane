use super::*;
use crate::{Carrier, Fault, STREAM_CREDIT, pair};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};

fn batch(values: impl IntoIterator<Item = i64>) -> Msg {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap())
}
fn first(msg: Option<Msg>) -> i64 {
    let Some(Msg::Batch(b)) = msg else { panic!() };
    b.column(0).as_primitive::<Int64Type>().value(0)
}
async fn error(s: &Stream) -> String {
    s.recv().await.unwrap_err().to_string()
}
#[tokio::test]
async fn credit_bounds_bytes_in_flight() {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let big = batch(0..1 << 20);
    let (cost, mut total) = (a.core.out.pack(big.clone()).unwrap().cost(), 0);
    for i in 0..5 {
        let tx = a.open(&format!("s{i}")).await.unwrap();
        while tx.credit() >= cost {
            tx.send(big.clone()).await.unwrap();
            total += cost;
        }
        assert!(total <= (i + 1) * STREAM_CREDIT && total <= LINK_CREDIT);
        let mut blocked = Box::pin(tx.send(big.clone()));
        assert!(futures::poll!(&mut blocked).is_pending(), "out of credit");
        if i == 4 {
            assert!(total + cost > LINK_CREDIT, "the link's credit binds");
            b.accept().await.unwrap().recv().await.unwrap();
            blocked.await.unwrap();
        }
    }
}
#[tokio::test]
async fn a_message_received_owed_holds_its_credit_until_dropped() {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let (tx, msg) = (a.open("s").await.unwrap(), batch(0..1 << 16));
    tx.send(msg.clone()).await.unwrap();
    let rx = b.accept().await.unwrap();
    let (got, owed) = rx.recv_owed().await.unwrap().unwrap();
    assert_eq!(got, msg);
    let back = async |tx: &Stream| {
        while tx.credit() < STREAM_CREDIT {
            tokio::task::yield_now().await;
        }
    };
    let short = std::time::Duration::from_millis(300);
    assert!(
        tokio::time::timeout(short, back(&tx)).await.is_err(),
        "the owed message's credit is still spent"
    );
    drop(owed);
    tokio::time::timeout(std::time::Duration::from_secs(5), back(&tx))
        .await
        .expect("dropped, it is granted back");
}
#[tokio::test]
async fn a_worker_call_and_a_live_edge_hold_less_credit_and_a_bigger_message_goes_alone() {
    let (a, b) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let (call, edge) = (a.open("call/1").await.unwrap(), a.open("edge/1/2/3").await.unwrap());
    assert_eq!((call.credit(), edge.credit()), (4 << 20, 8 << 20), "both ends name them alike");
    let big = batch(0..1 << 20); // 8 MiB: past the call's credit, it takes all of it
    call.send(big.clone()).await.unwrap();
    assert_eq!(call.credit(), 0);
    let mut blocked = Box::pin(call.send(big.clone()));
    assert!(futures::poll!(&mut blocked).is_pending(), "the next one waits for it to be read");
    let rx = b.accept().await.unwrap();
    assert_eq!(rx.name(), "call/1");
    assert_eq!(rx.recv().await.unwrap(), Some(big.clone()), "read, its credit comes back whole");
    tokio::time::timeout(std::time::Duration::from_secs(5), blocked).await.unwrap().unwrap();
}
#[test]
fn seq_makes_resends_exactly_once_in_order() {
    let (mut inbox, mut got) = (Inbox::default(), vec![]);
    let msg = |s: u64| Item::Msg(batch([s as i64]), 1);
    [1, 0, 1].into_iter().for_each(|s| inbox.put(s, msg(s)));
    inbox.put(3, Item::End(End::Closed));
    [0, 2, 2].into_iter().for_each(|s| inbox.put(s, msg(s)));
    while let Some(Ok(Some((m, _)))) = inbox.take() {
        got.push(first(Some(m)));
    }
    assert_eq!(got, [0, 1, 2]);
    assert!(matches!(inbox.take(), Some(Ok(None))), "stays closed");
}
#[tokio::test]
async fn close_and_error_reach_the_peer() {
    let faults = Faults::default();
    let (a, b) = pair(Carrier::Mem(faults.clone())).await.unwrap();
    let (tx, dropped, cut) = (a.open("t").await, a.open("d").await, a.open("c").await);
    let (tx, cut) = (tx.unwrap(), cut.unwrap());
    let (rx, rd, rc) = (b.accept().await.unwrap(), b.accept().await.unwrap(), b.accept().await.unwrap());
    tx.send(batch([1])).await.unwrap();
    tx.close().await;
    assert!(tx.send(batch([2])).await.is_err(), "closed for sending");
    assert_eq!(first(rx.recv().await.unwrap()), 1);
    assert!(rx.recv().await.unwrap().is_none() && rx.recv().await.unwrap().is_none());
    drop(dropped);
    assert!(error(&rd).await.contains("dropped"));
    faults.inject("c", Fault::Cut);
    assert!(cut.send(batch([3])).await.is_err() && error(&rc).await.contains("cut"));
    faults.inject("t", Fault::Hold);
    let held = b.open("t2").await.unwrap();
    let mut send = Box::pin(held.send(batch([4])));
    assert!(futures::poll!(&mut send).is_pending() && faults.held("t") == 1);
    faults.clear("t");
    send.await.unwrap();
    // Once one end is gone, the other's sends and reads fail, and accept ends.
    let huge = batch(0..4 << 20);
    held.send(huge.clone()).await.unwrap();
    let mut stuck = Box::pin(held.send(huge));
    assert!(futures::poll!(&mut stuck).is_pending(), "out of credit");
    drop((a, tx, cut));
    assert!(stuck.await.is_err() && error(&held).await.contains("link"));
    assert!(b.accept().await.is_none());
}
#[tokio::test]
async fn failing_a_stream_ends_a_send_waiting_on_a_silent_peer() {
    let faults = Faults::default();
    let (a, _b) = pair(Carrier::Mem(faults.clone())).await.unwrap();
    // A peer gone silent: one send waits on a hold, another for credit it never grants back.
    let (held, starved) = (Arc::new(a.open("h").await.unwrap()), Arc::new(a.open("s").await.unwrap()));
    faults.inject("h", Fault::Hold);
    let big = batch(0..4 << 20);
    starved.send(big.clone()).await.unwrap();
    let sends = [(held.clone(), batch([1])), (starved.clone(), big)]
        .map(|(s, m)| tokio::spawn(async move { s.send(m).await }));
    fg_testkit::eventually(std::time::Duration::from_secs(5), async || faults.held("h") == 1).await;
    for s in [held, starved] {
        let fail = tokio::time::timeout(std::time::Duration::from_secs(5), s.fail("fenced"));
        fail.await.expect("the fail does not wait behind the send");
    }
    for send in sends {
        assert!(send.await.unwrap().is_err(), "the waiting send fails at once");
    }
}
