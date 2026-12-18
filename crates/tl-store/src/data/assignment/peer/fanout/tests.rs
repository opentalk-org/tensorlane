use super::*;
use arrow_array::{ArrayRef, Int64Array};

fn page(values: Vec<i64>) -> RecordBatch {
    let a: ArrayRef = Arc::new(Int64Array::from(values));
    RecordBatch::try_from_iter([("v", a)]).unwrap()
}

fn readers_and_senders() -> (Vec<Reader>, Vec<Sender<Message>>) {
    let mut feeds = Map::new();
    let mut senders = Vec::new();
    for name in ["a", "b", "c"] {
        let (tx, rx) = mpsc::channel(1);
        feeds.insert(name.to_owned(), rx);
        senders.push(tx);
    }
    let streams = readers(feeds, None).0.into_values().map(|r| r.into_inner().unwrap().unwrap()).collect();
    (streams, senders)
}

#[tokio::test]
async fn reverse_drain_one_credit_close_releases_all() -> Result<()> {
    let (mut streams, senders) = readers_and_senders();
    for index in 0..5 {
        for (i, tx) in senders.iter().enumerate() {
            tx.try_send(Some(page(vec![10 * i as i64 + index]))).unwrap();
            assert_eq!(tx.capacity(), 0);
        }
        assert_eq!(streams[2].try_next().await?, Some(page(vec![20 + index])));
        assert!(senders.iter().all(|tx| tx.capacity() == 1));
    }
    for tx in &senders {
        tx.try_send(None).unwrap();
    }
    assert!(streams[2].try_next().await?.is_none());
    for index in 0..5 {
        assert_eq!(streams[1].try_next().await?, Some(page(vec![10 + index])));
    }
    assert!(streams[1].try_next().await?.is_none());
    // Drop with the entire first slot unread.
    drop(streams);
    assert!(senders.iter().all(Sender::is_closed));
    Ok(())
}

#[tokio::test]
async fn detach_and_interrupted_delivery() -> Result<()> {
    let (mut streams, senders) = readers_and_senders();
    drop(streams.remove(1));
    for tx in &senders {
        tx.try_send(Some(page(vec![7]))).unwrap();
    }
    assert_eq!(streams[1].try_next().await?, Some(page(vec![7])));
    assert!(senders[1].is_closed());
    assert_eq!(senders[1].capacity(), 1);
    assert!(!senders[0].is_closed());
    drop(senders);
    assert_eq!(streams[1].try_next().await.unwrap_err(), invalid("stream interrupted before terminal"));
    Ok(())
}

#[tokio::test]
async fn partial_terminal_is_not_eof() {
    let (mut streams, senders) = readers_and_senders();
    senders[0].try_send(None).unwrap();
    senders[1].try_send(Some(page(vec![7]))).unwrap();
    senders[2].try_send(None).unwrap();
    assert_eq!(streams[2].try_next().await.unwrap_err(), invalid("inconsistent iterator terminal"));
}

fn lagging() -> Fanout {
    let slots = [vec![2, 3], vec![7, 8]]
        .into_iter()
        .map(|values| {
            let mut lag = Lag::default();
            lag.push(page(values));
            Slot { channel: mpsc::channel(1).1, alive: Weak::new(), lag }
        })
        .collect();
    Fanout { slots, closed: true, consumed: 0 }
}

#[tokio::test]
async fn spill_capacity_counts_every_argument() -> Result<()> {
    let mut peer = lagging();
    assert_eq!(peer.limit(0, MIB).await.unwrap_err(), runtime("iterator spill capacity exhausted"));
    assert_eq!(peer.slots.iter().map(|s| s.lag.disk).sum::<usize>(), MIB);
    let mut peer = lagging();
    peer.limit(0, 2 * MIB).await?;
    assert!(peer.slots.iter().all(|s| s.lag.bytes == 0 && s.lag.disk == MIB));
    assert_eq!(peer.pull(1).await?, Some(page(vec![7, 8])));
    assert_eq!(peer.slots[1].lag.disk, 0);
    peer.slots[0].lag.push(page(vec![4]));
    peer.slots[0].lag.push(page(vec![5, 6]));
    peer.limit(0, 2 * MIB).await?;
    peer.slots[0].lag.push(page(vec![9]));
    for values in [vec![2, 3], vec![4, 5, 6], vec![9]] {
        assert_eq!(peer.pull(0).await?, Some(page(values)));
    }
    assert!(peer.pull(0).await?.is_none());
    assert!(peer.slots.iter().all(|s| s.lag.bytes == 0 && s.lag.disk == 0));
    Ok(())
}

#[tokio::test]
async fn waiting_for_next_does_not_lock_out_a_lagging_consumer() -> Result<()> {
    let (wake, ready) = watch::channel(0);
    let (tx, rx) = mpsc::channel(1);
    let (ty, ry) = mpsc::channel(1);
    let (mut slots, _) = readers(Map::from([(0, rx), (1, ry)]), Some(ready));
    let mut fast = slots.remove(&0).unwrap().into_inner().unwrap().unwrap();
    let mut slow = slots.remove(&1).unwrap().into_inner().unwrap().unwrap();
    tx.try_send(Some(page(vec![1]))).unwrap();
    ty.try_send(Some(page(vec![2]))).unwrap();
    wake.send_replace(1);
    assert_eq!(fast.try_next().await?, Some(page(vec![1])));
    let mut next = std::pin::pin!(fast.try_next());
    assert!(futures::poll!(&mut next).is_pending());
    // No additional producer yield. The lagged page must already be readable.
    assert_eq!(futures::poll!(slow.try_next()), std::task::Poll::Ready(Ok(Some(page(vec![2])))));
    drop(slow);
    tx.try_send(None).unwrap();
    ty.try_send(None).unwrap();
    wake.send_replace(2);
    assert!(next.await?.is_none());
    assert!(ty.is_closed());
    assert_eq!((tx.capacity(), ty.capacity()), (1, 1));
    Ok(())
}
