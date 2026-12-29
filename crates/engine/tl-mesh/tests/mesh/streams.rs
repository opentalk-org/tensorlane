//! Shuffles under tight memory, and consumers that are not who or where they should be.
use std::time::Duration;

use futures_util::StreamExt;
use tl_core::Error;
use tl_mesh::{Credit, Mesh, ShuffleSpec};

use crate::support::{Cluster, Node, Options, bytes, frame, soon};

fn spec(consumers: u32, producers: &[&str]) -> ShuffleSpec {
    let producers = producers.iter().map(|peer| (*peer).to_owned()).collect();
    ShuffleSpec { partitions: 1, consumers, producers }
}

async fn push(node: &Node, seq: u64, size: usize, last: bool) {
    let frame = frame("sort", 0, seq, bytes(seq, size), last);
    soon(node.mesh.push_shuffle("run", frame)).await.unwrap();
}

#[tokio::test]
async fn one_slot_without_overflow_is_enough() {
    for region in ["eu", "us"] {
        let cluster = Cluster::new();
        let a = cluster.node("a").await;
        let ram = Credit { frames: 1, bytes: 1 << 20 };
        let b = cluster.node_with("b", Options { region, ram, spill: 0, ..Options::default() }).await;
        a.meet(&["b"]).await;
        for node in [&a, &b] {
            node.mesh.declare_shuffle("run", "sort", spec(1, &["b"])).unwrap();
        }
        // Far less than a quarter of the window, so nothing but the idle stream makes `a` confirm them.
        let mut stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
        let producer = async {
            for seq in 0..50 {
                push(&b, seq, 10, seq == 49).await;
            }
        };
        let consumer = async {
            for seq in 0..50 {
                assert_eq!(soon(stream.next()).await.unwrap().unwrap().payload, bytes(seq, 10));
            }
            assert!(soon(stream.next()).await.is_none());
        };
        tokio::join!(producer, consumer);
    }
}

#[tokio::test]
async fn only_one_peer_reads_as_a_consumer() {
    let cluster = Cluster::new();
    let short = Options { stale_ms: 300, ..Options::default() };
    let (a, b) = (cluster.node_with("a", short.clone()).await, cluster.node_with("b", short.clone()).await);
    let c = cluster.node_with("c", short).await;
    for node in [&a, &c] {
        node.meet(&["b"]).await;
    }
    b.meet(&["a", "c"]).await;
    for node in [&a, &b, &c] {
        node.mesh.declare_shuffle("run", "sort", spec(2, &["b"])).unwrap();
    }
    push(&b, 0, 10, false).await;
    push(&b, 1, 10, false).await;
    let mut own = a.mesh.open_shuffle_as(1, "run", "sort", 0).unwrap();
    soon(own.next()).await.unwrap().unwrap();
    // `c` is a member, but not this consumer.
    let mut spoofed = c.mesh.open_shuffle_as(1, "run", "sort", 0).unwrap();
    let refused = soon(spoofed.next()).await.unwrap();
    assert!(matches!(refused, Err(Error::PermissionDenied(_))), "{refused:?}");
    assert_eq!(soon(own.next()).await.unwrap().unwrap().seq, 1, "the real one goes on");
    let mut other = c.mesh.open_shuffle_as(0, "run", "sort", 0).unwrap();
    assert_eq!(soon(other.next()).await.unwrap().unwrap().seq, 0);
    assert!(soon(c.mesh.open_shuffle_as(2, "run", "sort", 0).unwrap().next()).await.unwrap().is_err());
}

#[tokio::test]
async fn a_consumer_that_gives_up_while_disconnected_frees_its_producer() {
    let cluster = Cluster::new();
    let a = cluster.node("a").await;
    let ram = Credit { frames: 1, bytes: 1 << 20 };
    let mut b = cluster.node_with("b", Options { ram, spill: 0, ..Options::default() }).await;
    for node in [&a, &b] {
        node.mesh.declare_shuffle("run", "sort", spec(1, &["b"])).unwrap();
    }
    // `a` cannot connect: nothing listens at the address that it knows.
    let real = std::mem::replace(&mut b.info.addr, "127.0.0.1:1".into());
    b.beat().await;
    a.sees("b", "127.0.0.1:1").await;
    let stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    push(&b, 0, 10, false).await;
    b.info.addr = real.clone();
    b.beat().await;
    a.sees("b", &real).await;
    drop(stream);
    // Nobody reads any more, so the single slot becomes free again and again.
    for seq in 1..5 {
        push(&b, seq, 10, false).await;
    }
}

#[tokio::test]
async fn a_slow_start_is_no_failure_and_producers_are_distinct() {
    let cluster = Cluster::new();
    let (a, b) = (cluster.node("a").await, cluster.node("b").await);
    a.meet(&["b"]).await;
    assert!(a.mesh.declare_shuffle("run", "sort", spec(1, &["b", "a", "b"])).is_err(), "listed twice");
    a.mesh.declare_shuffle("run", "sort", spec(1, &["b"])).unwrap();
    let mut stream = a.mesh.open_shuffle("run", "sort", 0).await.unwrap();
    let early = tokio::time::timeout(Duration::from_millis(200), stream.next()).await;
    assert!(early.is_err(), "the producer has yet to declare the stage");
    b.mesh.declare_shuffle("run", "sort", spec(1, &["b"])).unwrap();
    push(&b, 0, 10, true).await;
    assert_eq!(soon(stream.next()).await.unwrap().unwrap().payload, bytes(0, 10));
}
