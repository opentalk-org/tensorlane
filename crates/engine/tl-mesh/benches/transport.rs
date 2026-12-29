//! Every carrier, measured through the public API. Run with
//! `cargo bench --offline --locked -p tl-mesh --bench transport`.
//!
//! The simulated link delays all bytes by 100 ms in each direction, but not the TCP handshake. It does not
//! limit bandwidth or lose packets. Payloads are not checked for their content.
#[allow(dead_code, reason = "shared with the tests, which need more of it")]
#[path = "../tests/mesh/support.rs"]
mod support;

use std::hint::black_box;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use futures_util::future::join_all;
use tl_mesh::{Credit, FrameStream, Mesh, PayloadRef, ShuffleSpec, UnixTransport, in_process};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

use support::{Cluster, Node, Options, bytes, frame, soon};

const MIB: u64 = 1 << 20;
const SLOTS: u64 = 1024;
const ONE_WAY: Duration = Duration::from_millis(100);

fn main() {
    let runtime = |threads| {
        tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build().unwrap()
    };
    runtime(2).block_on(same_host());
    let runtime = runtime(4);
    // Both peers and the link share the only thread of the first trial.
    let single = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    for (name, runtime, sockets) in [("one thread", &single, 1), ("four threads", &runtime, 4)] {
        println!("\n200 ms round trip, 512 MiB of 1 MiB frames after one warm window, {SLOTS} slots, {name}");
        for window in [32, 128, 256] {
            runtime.block_on(far(window * MIB, sockets));
        }
    }
    println!("\nloopback TLS, 256 MiB over 4 streams, 256 KiB frames, 8 MiB per stream");
    for sockets in [1, 4, 4, 1] {
        runtime.block_on(parallel(sockets));
    }
}

fn report(name: &str, count: u64, size: usize, elapsed: Duration) {
    let (seconds, bytes) = (elapsed.as_secs_f64(), count as f64 * size as f64);
    println!(
        "{name:26} {size:>8} B {:>10.2} us/frame {:>9.0} MiB/s",
        seconds * 1e6 / count as f64,
        bytes / seconds / MIB as f64
    );
}

async fn same_host() {
    let window = Credit { frames: SLOTS, bytes: 32 * MIB };
    for size in [64, 64 << 10, 1 << 20] {
        let count = (512 * MIB / size as u64).min(100_000);
        let payload = bytes(1, size);

        let (sender, mut receiver) = in_process(window).unwrap();
        let start = Instant::now();
        let send = async {
            for seq in 0..count {
                sender.send(frame("bench", 0, seq, payload.clone(), false)).await.unwrap();
            }
        };
        let receive = async {
            for _ in 0..count {
                black_box(receiver.recv().await.unwrap());
            }
        };
        tokio::join!(send, receive);
        report("in-process", count, size, start.elapsed());

        let count = count.min(20_000);
        let (a, b) = UnixTransport::pair().unwrap();
        let (a, b) = (UnixTransport::new(a, window).unwrap(), UnixTransport::new(b, window).unwrap());
        a.send("bench", payload.clone()).await.unwrap();
        b.recv("bench").await.unwrap();
        let start = Instant::now();
        let send = async {
            for _ in 0..count {
                a.send("bench", payload.clone()).await.unwrap();
            }
        };
        let receive = async {
            for _ in 0..count {
                let PayloadRef::Bytes(data) = b.recv("bench").await.unwrap() else { unreachable!() };
                black_box(data.last());
            }
        };
        tokio::join!(send, receive);
        report("memfd over a Unix socket", count, size, start.elapsed());
    }
}

/// A consumer and a producer, connected through `link` if there is one.
struct Pair {
    consumer: Node,
    producer: Node,
    _cluster: Cluster,
    _link: Option<JoinSet<()>>,
}

impl Pair {
    async fn new(sockets: usize, window: Credit, delayed: bool) -> Self {
        let cluster = Cluster::new();
        // Room for everything, so that no stream waits for another. The payloads share one buffer.
        let ram = Credit { frames: 4 * SLOTS, bytes: 4 << 30 };
        let options =
            Options { window, ram, connections: sockets, heartbeat_ms: 200, spill: 0, ..Options::default() };
        let mut producer = cluster.node_with("producer", options.clone()).await;
        let link = if delayed {
            let (addr, link) = delay(producer.info.addr.clone()).await;
            producer.info.addr = addr;
            producer.beat().await;
            Some(link)
        } else {
            None
        };
        let consumer = cluster.node_with("consumer", options).await;
        let peers = consumer.mesh.peers().await.unwrap();
        assert!(peers.iter().any(|peer| peer.addr == producer.info.addr));
        Self { consumer, producer, _cluster: cluster, _link: link }
    }

    fn declare(&self, stage: &str, partitions: u32) {
        let spec = ShuffleSpec { partitions, consumers: 1, producers: vec!["producer".into()] };
        for node in [&self.producer, &self.consumer] {
            node.mesh.declare_shuffle("run", stage, spec.clone()).unwrap();
        }
    }

    async fn open(&self, stage: &str, partition: u32) -> FrameStream {
        self.consumer.mesh.open_shuffle("run", stage, partition).await.unwrap()
    }

    /// Push payloads `from..to`. `last` ends the stream.
    async fn push(
        &self,
        stage: &str,
        partition: u32,
        (from, to): (u64, u64),
        last: bool,
        payload: PayloadRef,
    ) {
        for seq in from..to {
            let frame = frame(stage, partition, seq, payload.clone(), last && seq + 1 == to);
            self.producer.mesh.push_shuffle("run", frame).await.unwrap();
        }
    }

    /// Time until the only payload of a new stream arrives.
    async fn first(&self, stage: &str) -> Duration {
        self.declare(stage, 1);
        self.push(stage, 0, (0, 1), true, bytes(1, 1000)).await;
        let start = Instant::now();
        self.open(stage, 0).await.next().await.unwrap().unwrap();
        start.elapsed()
    }

    /// Read `count` frames on every stream after `warm` others. Returns the time from the simultaneous release
    /// of all producers, when the streams are warm and nothing is on its way, to the last frame.
    async fn transfer(&self, streams: u32, warm: u64, count: u64, size: usize) -> Duration {
        self.declare("bulk", streams);
        let payload = bytes(1, size);
        let release = Barrier::new(streams as usize + 1);
        let pushes = (0..streams).map(|partition| {
            let (release, payload) = (&release, payload.clone());
            async move {
                self.push("bulk", partition, (0, warm), false, payload.clone()).await;
                release.wait().await;
                self.push("bulk", partition, (warm, warm + count), true, payload).await;
            }
        });
        let read = async {
            let mut inputs = join_all((0..streams).map(|partition| self.open("bulk", partition))).await;
            let read = async |inputs: &mut Vec<FrameStream>, count: u64| {
                let read = inputs.iter_mut().map(|input| async move {
                    for _ in 0..count {
                        black_box(input.next().await.unwrap().unwrap());
                    }
                });
                join_all(read).await;
            };
            read(&mut inputs, warm).await;
            // Asking for more returns the credit of the warm frames. Wait until it is back.
            let early = inputs.iter_mut().map(|input| tokio::time::timeout(3 * ONE_WAY, input.next()));
            assert!(join_all(early).await.iter().all(Result::is_err), "a warm frame is left");
            release.wait().await;
            let start = Instant::now();
            read(&mut inputs, count).await;
            start.elapsed()
        };
        // Fails if the transfer hangs.
        soon(async { tokio::join!(join_all(pushes), read).1 }).await
    }
}

async fn far(window: u64, sockets: u32) {
    let streams = sockets;
    let per_stream = Credit { frames: SLOTS / u64::from(streams), bytes: window / u64::from(streams) };
    let pair = Pair::new(sockets as usize, per_stream, true).await;
    let cold = pair.first("cold").await;
    // The others dial on their own first stream.
    for i in 1..sockets {
        pair.first(&format!("cold-{i}")).await;
    }
    assert_eq!(pair.consumer.mesh.handshakes(), u64::from(sockets));
    let reused = pair.first("reused").await;
    for i in 1..sockets {
        pair.first(&format!("reused-{i}")).await;
    }
    let total = 512;
    let warm = window / MIB / u64::from(streams);
    let elapsed = pair.transfer(streams, warm, total / u64::from(streams), MIB as usize).await;
    assert_eq!(pair.consumer.mesh.handshakes(), u64::from(sockets), "streams reuse connections");
    println!(
        "{:>4} MiB window, {sockets} socket(s) {:>7.0} MiB/s (window allows {:>5}); first payload: new connection {:.0} ms, reused {:.0} ms",
        window / MIB,
        total as f64 / elapsed.as_secs_f64(),
        window / MIB * 5,
        cold.as_secs_f64() * 1e3,
        reused.as_secs_f64() * 1e3,
    );
}

async fn parallel(sockets: usize) {
    let (streams, size) = (4, 256 << 10);
    let pair = Pair::new(sockets, Credit { frames: SLOTS, bytes: 8 * MIB }, false).await;
    let elapsed = pair.transfer(streams, 32, 256, size).await;
    assert_eq!(pair.consumer.mesh.handshakes(), sockets as u64);
    report(&format!("{sockets} socket(s)"), 256 * u64::from(streams), size, elapsed);
}

/// Forward connections to `to`. Bytes arrive `ONE_WAY` later.
async fn delay(to: String) -> (String, JoinSet<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut link = JoinSet::new();
    link.spawn(async move {
        let mut directions = JoinSet::new();
        while let Ok((near, _)) = listener.accept().await {
            let far = TcpStream::connect(&to).await.unwrap();
            for socket in [&near, &far] {
                socket.set_nodelay(true).unwrap();
            }
            let ((near_in, near_out), (far_in, far_out)) = (near.into_split(), far.into_split());
            for (mut input, mut output) in [(near_in, far_out), (far_in, near_out)] {
                let (queue, mut delayed) = tokio::sync::mpsc::unbounded_channel();
                directions.spawn(async move {
                    loop {
                        let mut data = bytes::BytesMut::with_capacity(256 << 10);
                        match input.read_buf(&mut data).await {
                            Ok(1..) if queue.send((Instant::now() + ONE_WAY, data)).is_ok() => {}
                            _ => return,
                        }
                    }
                });
                directions.spawn(async move {
                    while let Some((due, data)) = delayed.recv().await {
                        tokio::time::sleep_until(due.into()).await;
                        if output.write_all(&data).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }
    });
    (addr, link)
}
