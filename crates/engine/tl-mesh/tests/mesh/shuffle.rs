//! Streams of a stage between peers.
use std::sync::Arc;

use futures_util::StreamExt;
use tl_mesh::{
    Credit, FrameStream, Mesh, PayloadRef, ShuffleProducer, ShuffleSpec, SpoolFrame, StreamFrame,
    TransportTier,
};

use crate::local::batch;
use crate::support::{Cluster, Node, Options, bytes, frame, soon};

fn spec(partitions: u32, consumers: u32, producers: &[&str]) -> ShuffleSpec {
    ShuffleSpec {
        partitions,
        consumers,
        producers: producers.iter().map(|peer| (*peer).to_owned()).collect(),
    }
}

/// Push payloads until `end`, which is the last one of the partition.
async fn push(node: &Node, partition: u32, from: u64, end: u64, size: usize) {
    push_some(node, partition, from, end - 1, size).await;
    let frame = frame("sort", partition, end - 1, bytes(end - 1, size), true);
    soon(node.mesh.push_shuffle("run", frame)).await.unwrap();
}

async fn push_some(node: &Node, partition: u32, from: u64, to: u64, size: usize) {
    for seq in from..to {
        let frame = frame("sort", partition, seq, bytes(seq, size), false);
        soon(node.mesh.push_shuffle("run", frame)).await.unwrap();
    }
}

async fn collect(stream: FrameStream) -> Vec<StreamFrame> {
    soon(stream.map(|frame| frame.unwrap()).collect()).await
}

#[tokio::test]
async fn partitions_from_all_producers_arrive_in_order_on_every_carrier() {
    for (region, tier) in [("eu", TransportTier::TcpMtls), ("us", TransportTier::QuicMtls)] {
        let cluster = Cluster::new();
        let a = cluster.node("a").await;
        let b = cluster.node_with("b", Options { region, ..Options::default() }).await;
        a.meet(&["b"]).await;
        b.meet(&["a"]).await;
        let spec = spec(2, 1, &["b", "a"]);
        a.mesh.declare_shuffle("run", "sort", spec.clone()).unwrap();
        // The consumer asks before the other producer knows the stage.
        let stream = a.mesh.open_shuffle("run", "sort", 1).await.unwrap();
        let reader = tokio::spawn(collect(stream));
        push(&a, 1, 0, 3, 10).await;
        b.mesh.declare_shuffle("run", "sort", spec).unwrap();
        push(&b, 1, 0, 5, 3 << 20).await;
        let frames = soon(reader).await.unwrap();
        let expected = (0..5).map(|seq| (tier, bytes(seq, 3 << 20)));
        let expected = expected.chain((0..3).map(|seq| (TransportTier::InProcess, bytes(seq, 10))));
        assert!(frames.iter().map(|frame| (frame.tier, frame.payload.clone())).eq(expected));
        assert!(frames.iter().map(|frame| (frame.seq, frame.end_of_stream)).eq((0..8).map(|i| (i, i == 7))));
        assert_eq!(a.mesh.handshakes(), 1);
    }
}

#[tokio::test]
async fn batches_and_empty_payloads_keep_their_content() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, 1, &["b"])).unwrap();
    }
    let payloads = [PayloadRef::Batch(batch(300_000)), bytes(0, 0), PayloadRef::Batch(batch(0))];
    for (seq, payload) in (0..).zip(&payloads) {
        let frame = frame("sort", 0, seq, payload.clone(), seq == 2);
        soon(b.mesh.push_shuffle("run", frame)).await.unwrap();
    }
    let frames = collect(a.mesh.open_shuffle("run", "sort", 0).await.unwrap()).await;
    assert!(frames.into_iter().map(|frame| frame.payload).eq(payloads));
}

#[tokio::test]
async fn a_stalled_consumer_holds_up_nobody_else() {
    let cluster = Cluster::new();
    let small = Credit { frames: 4, bytes: 1 << 20 };
    let options = Options { window: small, ram: small, ..Options::default() };
    let a = cluster.node_with("a", options.clone()).await;
    let b = cluster.node_with("b", options).await;
    a.meet(&["b"]).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(2, 1, &["b"])).unwrap();
    }
    let mut stalled = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    let ready = a.mesh.open_shuffle("run", "sort", 1).await.unwrap();
    let ready = tokio::spawn(collect(ready));
    // Far more than the window. It ends up in the spool.
    push(&b, 0, 0, 100, 100_000).await;
    push(&b, 1, 0, 100, 100_000).await;
    assert_eq!(soon(ready).await.unwrap().len(), 100);
    let mut seen = 0;
    while let Some(frame) = soon(stalled.next()).await {
        assert_eq!(frame.unwrap().payload, bytes(seen, 100_000));
        seen += 1;
    }
    assert_eq!(seen, 100);
}

#[tokio::test]
async fn independent_consumers_and_early_exits() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, 3, &["b"])).unwrap();
    }
    let open = |consumer| a.mesh.open_shuffle_as(consumer, "run", "sort", 0).unwrap();
    let (first, second, mut third) = (open(0), open(1), open(2));
    push_some(&b, 0, 0, 2, 10).await;
    soon(third.next()).await.unwrap().unwrap();
    // Gone for good, so nothing is kept for it.
    drop(third);
    push(&b, 0, 2, 50, 10).await;
    let (first, second) = tokio::join!(collect(first), collect(second));
    assert_eq!((first.len(), second.len()), (50, 50));
}

#[tokio::test]
async fn a_stream_continues_after_its_connection_breaks() {
    let cluster = Cluster::new();
    let (a, mut b) = (cluster.node("a").await, cluster.node("b").await);
    // The consumer reaches `b` through a proxy that can cut the connection.
    let proxy = Proxy::start(b.info.addr.clone()).await;
    b.info.addr = proxy.addr.clone();
    b.beat().await;
    soon(async {
        while a.mesh.peers().await.unwrap().iter().all(|peer| peer.addr != proxy.addr) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, 1, &["b"])).unwrap();
    }
    let mut stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    push_some(&b, 0, 0, 10, 1000).await;
    for seq in 0..5 {
        assert_eq!(soon(stream.next()).await.unwrap().unwrap().seq, seq);
    }
    proxy.cut();
    push(&b, 0, 10, 40, 1000).await;
    let rest = collect(stream).await;
    assert!(
        rest.iter().map(|frame| (frame.seq, frame.payload.clone())).eq((5..40).map(|i| (i, bytes(i, 1000))))
    );
    assert!(a.mesh.handshakes() >= 2);
}

#[tokio::test]
async fn a_closed_run_ends_its_streams() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, 1, &["b"])).unwrap();
    }
    assert!(b.mesh.declare_shuffle("run", "sort", spec(2, 1, &["b"])).is_err(), "another shape");
    let mut stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    push_some(&b, 0, 0, 1, 10).await;
    soon(stream.next()).await.unwrap().unwrap();
    b.mesh.close_run("run");
    assert!(b.mesh.push_shuffle("run", frame("sort", 0, 1, bytes(0, 1), false)).await.is_err());
    assert!(soon(stream.next()).await.unwrap().is_err(), "an incomplete stream must not look finished");
    assert!(soon(stream.next()).await.is_none());
    // One that comes late does not wait for the stage to appear.
    let mut late = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    assert!(soon(late.next()).await.unwrap().is_err());
}

/// One attempt with payloads of the given sizes, and whether it reaches its end.
async fn attempt(node: &Node, attempt: u32, sizes: &[usize], finish: bool) -> ShuffleProducer {
    let producer = node.mesh.produce_shuffle("run", "sort", attempt).unwrap();
    for (seq, size) in (0..).zip(sizes) {
        let last = finish && seq + 1 == sizes.len() as u64;
        soon(producer.push(0, SpoolFrame { seq, payload: bytes(seq, *size), last })).await.unwrap();
    }
    producer
}

#[tokio::test]
async fn attempts_of_a_producer_never_mix() {
    for reader in ["a", "b"] {
        let cluster = Cluster::new();
        let (a, b) = (cluster.node("a").await, cluster.node("b").await);
        a.meet(&["b"]).await;
        for node in [&a, &b] {
            node.mesh.declare_shuffle("run", "sort", spec(1, 1, &["b"])).unwrap();
        }
        let consumer = if reader == "a" { &a } else { &b };
        let open = || async { consumer.mesh.open_shuffle("run", "sort", 0).await.unwrap() };
        // The consumer already has a part of the first attempt when that one fails.
        let mut early = open().await;
        let first = attempt(&b, 1, &[10, 10, 10], false).await;
        soon(early.next()).await.unwrap().unwrap();
        drop(first);
        let rest: Vec<_> = soon(early.collect()).await;
        let (end, read) = rest.split_last().unwrap();
        assert!(end.is_err() && read.iter().all(Result::is_ok), "the first attempt has no end");

        // A consumer that comes before the next attempt waits for it.
        let waiting = tokio::spawn(collect(open().await));
        let second = attempt(&b, 2, &[4, 4], true).await;
        second.finish();
        let frames = soon(waiting).await.unwrap();
        assert!(frames.iter().map(|frame| frame.payload.clone()).eq([bytes(0, 4), bytes(1, 4)]));
        assert!(b.mesh.produce_shuffle("run", "sort", 1).is_err(), "an attempt that was overtaken");
    }
}

#[tokio::test]
async fn a_later_attempt_replaces_a_running_one() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, 1, &["b"])).unwrap();
    }
    let mut stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    let first = attempt(&b, 1, &[10], false).await;
    soon(stream.next()).await.unwrap().unwrap();
    let second = attempt(&b, 2, &[20, 20], true).await;
    let late = SpoolFrame { seq: 1, payload: bytes(1, 10), last: true };
    assert!(soon(first.push(0, late)).await.is_err());
    // The end of the old attempt does not touch the new one.
    drop(first);
    second.finish();
    assert!(soon(stream.next()).await.unwrap().is_err());
    let frames = collect(a.mesh.open_shuffle("run", "sort", 0).await.unwrap()).await;
    assert!(frames.iter().map(|frame| frame.payload.clone()).eq([bytes(0, 20), bytes(1, 20)]));
}

struct Proxy {
    addr: String,
    cut: Arc<tokio::sync::Notify>,
    _task: tokio::task::JoinSet<()>,
}

impl Proxy {
    async fn start(to: String) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let cut = Arc::new(tokio::sync::Notify::new());
        let mut task = tokio::task::JoinSet::new();
        task.spawn({
            let cut = cut.clone();
            async move {
                while let Ok((mut near, _)) = listener.accept().await {
                    let (to, cut) = (to.clone(), cut.clone());
                    tokio::spawn(async move {
                        let mut far = tokio::net::TcpStream::connect(to).await.unwrap();
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut near, &mut far) => {}
                            () = cut.notified() => {}
                        }
                    });
                }
            }
        });
        Self { addr, cut, _task: task }
    }

    fn cut(&self) {
        self.cut.notify_waiters();
    }
}
