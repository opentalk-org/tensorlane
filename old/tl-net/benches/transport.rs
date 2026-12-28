//! Run with cargo bench --locked -p tl-net --bench transport.
//! Single runtime thread, warm send buffers. Raw Unix reuses a single
//! receive buffer and writes one message per syscall. TLS delay applies to
//! application and handshake bytes on loopback, not to the TCP handshake.
#[path = "../tests/support/mod.rs"]
mod support;
use std::{
    hint::black_box,
    time::{Duration, Instant},
};
use tl_net::{Carrier, Channel, Connect, Credit, Payload, PeerStream, PoolLayout, in_process, unix};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UnixStream},
};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const COUNT: usize = 100_000;
const WINDOW: Credit = Credit { frames: 128, bytes: 32 << 20 };

fn report(name: &str, count: usize, size: usize, elapsed: Duration) {
    println!(
        "{name:15} {size:>8} B {:>9.1} ns/frame {:>8.1} MiB/s",
        elapsed.as_nanos() as f64 / count as f64,
        count as f64 * size as f64 / elapsed.as_secs_f64() / 1048576.
    );
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (a, b) = in_process(WINDOW, |_: &usize| Ok(8)).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(128);
    let start = Instant::now();
    for i in 0..COUNT {
        tx.send(i).await.unwrap();
        black_box(rx.recv().await.unwrap());
    }
    report("tokio mpsc", COUNT, 8, start.elapsed());
    a.send(0).await.unwrap();
    drop(b.receive().await.unwrap());
    let start = Instant::now();
    for i in 0..COUNT {
        a.send(i).await.unwrap();
        black_box(b.receive().await.unwrap().unwrap());
    }
    report("in_process", COUNT, 8, start.elapsed());
    for size in [64, 65536, 1 << 20] {
        let n = (128 * 1024 * 1024 / size).min(COUNT);
        let (mut a, mut b) = UnixStream::pair().unwrap();
        let data = vec![42; size];
        let mut buf = vec![0; size];
        let start = Instant::now();
        tokio::join!(
            async {
                for _ in 0..n {
                    a.write_all(&data).await.unwrap();
                }
            },
            async {
                for _ in 0..n {
                    b.read_exact(&mut buf).await.unwrap();
                    black_box(&buf);
                }
            }
        );
        report("raw unix", n, size, start.elapsed());
        let (a, b) = UnixStream::pair().unwrap();
        let uid = a.peer_cred().unwrap().uid();
        let a = unix(a, uid, &[WINDOW]).unwrap().pop().unwrap();
        let b = unix(b, uid, &[WINDOW]).unwrap().pop().unwrap();
        let data = bytes::Bytes::from(data);
        let single = Instant::now();
        send_n(&a, &b, &data, 1).await;
        println!("Unix first {size} B {:?}", single.elapsed());
        if size == 64 {
            latency("Unix", &a, &b).await;
        }
        let start = Instant::now();
        send_n(&a, &b, &data, n).await;
        a.finish().unwrap();
        assert!(b.receive().await.unwrap().is_none());
        report("tl unix", n, size, start.elapsed());
        b.finish().unwrap();
    }
    #[cfg(target_os = "linux")]
    descriptors().await;
    for rtt in [0, 50, 150, 200] {
        tcp(rtt).await;
    }
    for mib in [32, 128, 256] {
        pooled_rtt(mib).await;
    }
    allocations().await;
    std::thread::spawn(|| {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
        for connections in [1, 4, 4, 1] {
            rt.block_on(parallel(connections));
        }
    })
    .join()
    .unwrap();
}

async fn send_n(a: &Channel<Payload>, b: &Channel<Payload>, data: &bytes::Bytes, n: usize) {
    tokio::join!(
        async {
            for _ in 0..n {
                a.send(Payload::Bytes(data.clone())).await.unwrap();
            }
        },
        async {
            for _ in 0..n {
                let frame = b.receive().await.unwrap().unwrap();
                assert_eq!(frame.size(), data.len() as u64);
                black_box(frame);
            }
        }
    );
}

// Delay bytes in flight, not the next read. Keep enough bounded queue
// capacity for the 256 MiB trial even with partial socket reads.
async fn delayed(
    mut rx: tokio::net::tcp::OwnedReadHalf,
    mut tx: tokio::net::tcp::OwnedWriteHalf,
    delay: Duration,
) {
    let (queue, mut next) = tokio::sync::mpsc::channel(8192);
    let read = async move {
        loop {
            let mut chunk = bytes::BytesMut::with_capacity(65536);
            if !matches!(rx.read_buf(&mut chunk).await,Ok(n) if n>0) {
                break;
            }
            if queue.send((tokio::time::Instant::now() + delay, chunk)).await.is_err() {
                break;
            }
        }
    };
    let write = async move {
        while let Some((at, data)) = next.recv().await {
            if at > tokio::time::Instant::now() {
                tokio::time::sleep_until(at).await;
            }
            if tx.write_all(&data).await.is_err() {
                break;
            }
        }
    };
    tokio::join!(read, write);
}

async fn listen(rtt: u64) -> (TcpListener, std::net::SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut address = listener.local_addr().unwrap();
    if rtt != 0 {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let front = proxy.local_addr().unwrap();
        tokio::spawn(async move {
            let a = proxy.accept().await.unwrap().0;
            let b = TcpStream::connect(address).await.unwrap();
            a.set_nodelay(true).unwrap();
            b.set_nodelay(true).unwrap();
            let (ar, aw) = a.into_split();
            let (br, bw) = b.into_split();
            let delay = Duration::from_millis(rtt / 2);
            tokio::join!(delayed(ar, bw, delay), delayed(br, aw, delay));
        });
        address = front;
    }
    (listener, address)
}

async fn tcp(rtt: u64) {
    let window = Credit { frames: 1024, ..WINDOW };
    let peers = support::Peers::new(window);
    let (listener, address) = listen(rtt).await;
    let scope = "transport bench".to_string();
    let ticket = peers.ticket(address.to_string(), &scope, u64::MAX);
    let start = Instant::now();
    let (a, b) = tokio::join!(peers.client.open(ticket, &scope), async {
        peers
            .server
            .accept(listener.accept().await.unwrap().0, &peers.client_id, &scope, &[window], Carrier::Tls)
            .await
    });
    let (a, b) = (a.unwrap(), b.unwrap().remove(0));
    let warm = Instant::now();
    send_n(&a, &b, &bytes::Bytes::from_static(b"first"), 1).await;
    println!("TLS {rtt}ms added RTT, open {:?}, first payload after open {:?}", warm - start, warm.elapsed());
    if rtt == 0 {
        latency("TLS", &a, &b).await;
    }
    for size in [64, 65536, 1 << 20] {
        let n = if rtt == 0 {
            (128 * 1024 * 1024 / size).min(COUNT)
        } else {
            (64 * 1024 * 1024 / size).min(2048)
        };
        let data = bytes::Bytes::from(vec![42; size]);
        let start = Instant::now();
        send_n(&a, &b, &data, n).await;
        report("tl tls", n, size, start.elapsed());
    }
    a.finish().unwrap();
    b.finish().unwrap();
    assert!(a.receive().await.unwrap().is_none());
    assert!(b.receive().await.unwrap().is_none());
}

// Time a new logical stream after finishing an earlier one on the same
// TLS socket. Warm the data path for one window before timing whole cycles.
async fn pooled_rtt(mib: usize) {
    let peers = support::Peers::new(WINDOW);
    let (listener, address) = listen(200).await;
    let scope = "pooled RTT".to_string();
    let ticket = peers.ticket(address.to_string(), &scope, u64::MAX);
    let window = Credit { frames: 1024, bytes: (mib as u64) << 20 };
    let control = Credit { frames: 1, bytes: 64 };
    let budget = Credit { frames: window.frames + 1, bytes: window.bytes + 64 };
    let layout = PoolLayout::new(1, &[control, window], budget).unwrap();
    let incoming = layout.clone().incoming(peers.server.clone(), peers.client_id.clone(), scope.clone());
    let pool = layout.outgoing(peers.client.clone(), ticket, scope);
    let start = Instant::now();
    let (first, server) = tokio::join!(pool.open(0), async {
        incoming.accept(listener.accept().await.unwrap().0, Carrier::Tls).await.unwrap()
    });
    let cold = start.elapsed();
    let first = first.unwrap();
    first.finish().unwrap();
    server[0].1.finish().unwrap();
    assert!(first.receive().await.unwrap().is_none());
    assert!(server[0].1.receive().await.unwrap().is_none());
    let start = Instant::now();
    let a = pool.open(1).await.unwrap();
    let warm = start.elapsed();
    let b = &server[1].1;
    let data = bytes::Bytes::from(vec![42; 1 << 20]);
    send_n(&a, b, &data, mib).await;
    let start = Instant::now();
    send_n(&a, b, &data, 512).await;
    let elapsed = start.elapsed();
    println!("TLS 200ms added RTT, cold {cold:?}, reused {warm:?}");
    report(&format!("pool {mib} MiB"), 512, data.len(), elapsed);
    a.finish().unwrap();
    b.finish().unwrap();
    assert!(a.receive().await.unwrap().is_none());
    assert!(b.receive().await.unwrap().is_none());
}

async fn allocations() {
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let a = unix(a, uid, &[WINDOW]).unwrap().remove(0);
    let b = unix(b, uid, &[WINDOW]).unwrap().remove(0);
    let (tx, rx) = in_process(WINDOW, |_: &usize| Ok(8)).unwrap();
    let data = bytes::Bytes::from(vec![42; 65536]);
    let profiler = dhat::Profiler::builder().testing().build();
    tx.send(1).await.unwrap();
    drop(rx.receive().await.unwrap());
    let before = dhat::HeapStats::get();
    for x in 0..COUNT {
        tx.send(x).await.unwrap();
        drop(rx.receive().await.unwrap());
    }
    let local = dhat::HeapStats::get().total_blocks - before.total_blocks;
    send_n(&a, &b, &data, 1024).await;
    let before = dhat::HeapStats::get();
    send_n(&a, &b, &data, 4096).await;
    let socket = dhat::HeapStats::get().total_blocks - before.total_blocks;
    let small = bytes::Bytes::from(vec![9; 64]);
    send_n(&a, &b, &small, 1024).await;
    let before = dhat::HeapStats::get();
    send_n(&a, &b, &small, 4096).await;
    let tiny = dhat::HeapStats::get().total_blocks - before.total_blocks;
    drop(profiler);
    println!(
        "warm allocations, {local}/{COUNT} in process, {socket}/4096 Unix 64 KiB, {tiny}/4096 Unix 64 B"
    );
}

async fn latency(name: &str, a: &Channel<Payload>, b: &Channel<Payload>) {
    let mut samples = [Duration::ZERO; 1000];
    let data = bytes::Bytes::from_static(&[42; 64]);
    for t in &mut samples {
        let start = Instant::now();
        send_n(a, b, &data, 1).await;
        *t = start.elapsed();
    }
    samples.sort_unstable();
    println!("{name} warm single 64 B p50 {:?} p95 {:?}", samples[499], samples[949]);
}

#[cfg(target_os = "linux")]
async fn descriptors() {
    use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
    use std::fs::File;
    use tl_net::Sealed;
    let file = File::from(memfd_create("bench", MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING).unwrap());
    file.set_len(1 << 20).unwrap();
    fcntl_add_seals(&file, SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL).unwrap();
    let (a, b) = UnixStream::pair().unwrap();
    let uid = a.peer_cred().unwrap().uid();
    let a = unix(a, uid, &[WINDOW]).unwrap().remove(0);
    let b = unix(b, uid, &[WINDOW]).unwrap().remove(0);
    let n = 10000;
    let start = Instant::now();
    tokio::join!(
        async {
            for _ in 0..n {
                let frame = Sealed::new(file.try_clone().unwrap()).unwrap();
                a.send(Payload::Shared(frame)).await.unwrap();
            }
        },
        async {
            for _ in 0..n {
                let handle = b.receive().await.unwrap().unwrap();
                assert_eq!(handle.size(), 1 << 20);
            }
        }
    );
    println!("sealed 1 MiB descriptor only, {:.1} ns/transfer", start.elapsed().as_nanos() as f64 / n as f64);
}

// Compare sustained parallel TLS transfers at fixed stream count, aggregate
// credit, and CPU budget. Establish all connections outside the timed region.
async fn parallel(connections: usize) {
    const STREAMS: usize = 4;
    let peers = support::Peers::new(WINDOW);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut pairs = Vec::new();
    let windows = [Credit { frames: 32, bytes: 8 << 20 }; STREAMS];
    let layout = PoolLayout::new(connections, &windows, WINDOW).unwrap();
    let scope = "parallel".to_string();
    let ticket = peers.ticket(listener.local_addr().unwrap().to_string(), &scope, u64::MAX);
    let incoming = layout.clone().incoming(peers.server.clone(), peers.client_id.clone(), scope.clone());
    let pool = layout.outgoing(peers.client.clone(), ticket, scope);
    for index in 0..connections {
        let (client, server) = tokio::join!(pool.open(index), async {
            incoming.accept(listener.accept().await.unwrap().0, Carrier::Tls).await.unwrap()
        });
        let mut server = server.into_iter();
        pairs.push((client.unwrap(), server.next().unwrap().1));
        for (stream, endpoint) in server {
            pairs.push((pool.open(stream).await.unwrap(), endpoint));
        }
    }
    let size = 256 << 10;
    let data = bytes::Bytes::from(vec![42; size]);
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(STREAMS + 1));
    let mut streams = tokio::task::JoinSet::new();

    let n = 256;
    for (a, b) in pairs {
        let barrier = barrier.clone();
        let data = data.clone();
        streams.spawn(async move {
            send_n(&a, &b, &data, 32).await;
            barrier.wait().await;
            barrier.wait().await;
            send_n(&a, &b, &data, n).await;
            (a, b, Instant::now())
        });
    }
    barrier.wait().await;
    let start = Instant::now();
    barrier.wait().await;
    let mut finish = start;
    let mut endpoints = Vec::new();
    while let Some(stream) = streams.join_next().await {
        let (a, b, at) = stream.unwrap();
        finish = finish.max(at);
        endpoints.push((a, b));
    }
    report(&format!("4 streams/{connections} TCP"), STREAMS * n, size, finish - start);
    for (a, b) in endpoints {
        a.finish().unwrap();
        b.finish().unwrap();
        assert!(a.receive().await.unwrap().is_none());
        assert!(b.receive().await.unwrap().is_none());
    }
}
