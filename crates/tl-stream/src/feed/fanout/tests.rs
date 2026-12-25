use super::*;
use arrow_array::{ArrayRef, Int64Array};
use tl_core::runtime;

fn page(values: Vec<i64>) -> RecordBatch {
    let a: ArrayRef = Arc::new(Int64Array::from(values));
    RecordBatch::try_from_iter([("v", a)]).unwrap()
}

fn readers_and_senders() -> (Vec<Reader>, Vec<Sender<Message>>) {
    let mut feeds = Map::new();
    let mut senders = Vec::new();
    for name in ["a", "b", "c"] {
        let (tx, rx) = mpsc::channel(1);
        feeds.insert(name.to_owned(), (0, rx));
        senders.push(tx);
    }
    let streams =
        fan_out(feeds, None, None).0.into_values().map(|r| r.into_inner().unwrap().unwrap()).collect();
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

fn lagging(memory: usize, disk: usize) -> Fanout {
    let slots = [vec![2, 3], vec![7, 8]]
        .into_iter()
        .map(|values| {
            let mut lag = Lag::default();
            lag.push(page(values)).unwrap();
            Slot { port: 0, channel: mpsc::channel(1).1, alive: Weak::new(), lag }
        })
        .collect();
    Fanout { slots, routes: None, closed: true, consumed: 0, spool: Spool::new(memory, disk) }
}

#[tokio::test]
async fn spill_capacity_counts_every_argument() -> Result<()> {
    // Both lagging arguments share one file. Too little disk for both fails.
    let mut peer = lagging(0, 8);
    assert_eq!(peer.limit().await.unwrap_err(), runtime("iterator spill capacity exhausted"));
    assert_eq!(peer.spool.disk_used(), 0);
    let mut peer = lagging(0, MIB);
    peer.limit().await?;
    assert!(peer.slots.iter().all(|s| s.lag.bytes == 0 && s.lag.spilled() == 1));
    let used = peer.spool.disk_used();
    // Two tiny pages cost one block of one shared file, not a MiB each.
    assert_eq!(used, 4096);
    assert_eq!(peer.pull(1).await?, Some(page(vec![7, 8])));
    // The shared file stays charged until its last chunk is read.
    assert_eq!(peer.spool.disk_used(), used);
    peer.slots[0].lag.push(page(vec![4]))?;
    peer.slots[0].lag.push(page(vec![5, 6]))?;
    peer.limit().await?;
    peer.slots[0].lag.push(page(vec![9]))?;
    for values in [vec![2, 3], vec![4, 5, 6], vec![9]] {
        assert_eq!(peer.pull(0).await?, Some(page(values)));
    }
    assert!(peer.pull(0).await?.is_none());
    assert!(peer.slots.iter().all(|s| s.lag.bytes == 0 && s.lag.is_empty()));
    assert_eq!(peer.spool.disk_used(), 0);
    Ok(())
}

// A wide partitioned fan-out of small pages used to burn one MiB of a tiny
// per-domain disk share for each spill. Real bytes and shared files fit.
#[tokio::test]
async fn many_domains_of_small_pages_stay_within_bounds() -> Result<()> {
    let domains = 128;
    let mut queues: Vec<_> = (0..domains).map(|_| LagQueue::new(domains, 512 * MIB as u64)).collect();
    assert!(queues[0].spool.memory < 128 << 10);
    // A large shared buffer sliced into small pages is charged per slice.
    let wide = page((0..100_000).collect());
    for round in 0..100i64 {
        for (d, queue) in queues.iter_mut().enumerate() {
            for slot in 0..8 {
                let start = ((round as usize * 8 + slot) * 7 + d) % 99_000;
                queue.push(slot, wide.slice(start, 5)).await?;
            }
        }
    }
    for queue in &queues {
        assert!(queue.slots.values().map(|lag| lag.bytes).sum::<usize>() <= queue.spool.memory);
        assert!(queue.spool.disk_used() <= queue.spool.disk);
    }
    for (d, queue) in queues.iter_mut().enumerate() {
        for slot in 0..8 {
            // A spill coalesces a slot's queued pages. Rows and order remain.
            let mut values: Vec<i64> = Vec::new();
            while let Some(page) = queue.pop(slot).await? {
                values.extend(page.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter());
            }
            let expected: Vec<i64> = (0..100usize)
                .flat_map(|round| {
                    let start = ((round * 8 + slot) * 7 + d) % 99_000;
                    start as i64..start as i64 + 5
                })
                .collect();
            assert_eq!(values, expected);
        }
        assert_eq!(queue.spool.disk_used(), 0);
    }
    Ok(())
}

#[tokio::test]
async fn waiting_for_next_does_not_lock_out_a_lagging_consumer() -> Result<()> {
    let (wake, ready) = watch::channel(0);
    let (tx, rx) = mpsc::channel(1);
    let (ty, ry) = mpsc::channel(1);
    let (mut slots, _) = fan_out(Map::from([(0, (0, rx)), (1, (0, ry))]), Some(ready), None);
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

#[tokio::test]
async fn routed_sibling_is_readable_while_waiting_for_other_port() -> Result<()> {
    let (wake, ready) = watch::channel(0);
    let (tx, rx) = mpsc::channel(1);
    let (ty, ry) = mpsc::channel(1);
    let (route, routes) = mpsc::channel(1);
    let feeds = Map::from([(0, (0, rx)), (1, (1, ry))]);
    let (mut slots, _) = fan_out(feeds, Some(ready), Some(routes));
    let mut a = slots.remove(&0).unwrap().into_inner().unwrap().unwrap();
    let mut b = slots.remove(&1).unwrap().into_inner().unwrap().unwrap();
    let mut first = std::pin::pin!(a.try_next());
    for i in 1..=4 {
        ty.try_send(Some(page(vec![i]))).unwrap();
        route.try_send(Some(1)).unwrap();
        wake.send_modify(|x| *x += 1);
        assert!(futures::poll!(&mut first).is_pending());
        assert_eq!((ty.capacity(), route.capacity()), (1, 1));
        assert_eq!(futures::poll!(b.try_next()), std::task::Poll::Ready(Ok(Some(page(vec![i])))));
    }
    tx.try_send(Some(page(vec![5]))).unwrap();
    route.try_send(Some(0)).unwrap();
    wake.send_modify(|x| *x += 1);
    assert_eq!(first.await?, Some(page(vec![5])));
    tx.try_send(None).unwrap();
    ty.try_send(None).unwrap();
    route.try_send(None).unwrap();
    wake.send_modify(|x| *x += 1);
    assert!(b.try_next().await?.is_none());
    assert_eq!((tx.capacity(), ty.capacity(), route.capacity()), (1, 1, 1));
    Ok(())
}

#[tokio::test]
async fn interrupted_route_is_not_end_of_empty_leg() {
    let (_tx, rx) = mpsc::channel(1);
    let (_ty, ry) = mpsc::channel(1);
    let (route, routes) = mpsc::channel(1);
    let feeds = Map::from([(0, (0, rx)), (1, (1, ry))]);
    let (mut slots, _) = fan_out(feeds, None, Some(routes));
    let mut a = slots.remove(&0).unwrap().into_inner().unwrap().unwrap();
    drop(route);
    assert_eq!(a.try_next().await.unwrap_err(), invalid("stream interrupted before terminal"));
}

#[tokio::test]
async fn route_terminal_rejects_lost_leg() {
    let (tx, rx) = mpsc::channel(1);
    let (ty, ry) = mpsc::channel(1);
    let (route, routes) = mpsc::channel(1);
    let feeds = Map::from([(0, (0, rx)), (1, (1, ry))]);
    let (mut slots, _) = fan_out(feeds, None, Some(routes));
    let mut a = slots.remove(&0).unwrap().into_inner().unwrap().unwrap();
    tx.try_send(None).unwrap();
    ty.try_send(Some(page(vec![3]))).unwrap();
    route.try_send(None).unwrap();
    assert_eq!(a.try_next().await.unwrap_err(), invalid("inconsistent iterator terminal"));
}

#[tokio::test]
async fn partitioned_lag_preserves_record_projections_and_discards_abandoned_slots() -> Result<()> {
    let a: ArrayRef = Arc::new(Int64Array::from(vec![Some(3), None]));
    let b: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let pair = RecordBatch::try_from_iter([("first", a), ("second", b)]).unwrap();
    let mut queue = LagQueue::new(1, MIB as u64);
    queue.spool.memory = 0;
    queue.push(0, pair.clone()).await?;
    queue.discard(0);
    queue.push(1, pair.clone()).await?;
    assert_eq!(queue.pop(1).await?, Some(pair));
    assert_eq!(queue.pop(0).await?, None);
    assert_eq!(queue.pop(1).await?, None);
    Ok(())
}
