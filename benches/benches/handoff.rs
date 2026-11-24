//! A tensor handed from one worker to another through the node (design §6: "queues pass
//! handles"): worker A sends a batch to the node runtime N, which forwards it to worker B;
//! B reads the first and last element and answers, and N answers A. All three are
//! processes' connections in this one process, over Unix sockets with shared memory.
//!
//! - `shared`: A's buffer already lives in a shared-memory file (registered as such): it is
//!   named, never copied; N and B map the file.
//! - `private`: A's buffer is private: copied once into A's arena; N forwards the region it
//!   mapped by name, B maps A's arena.
//! - `unix`: no shared memory (another host id on the socket): every hop copies the bytes.
//!
//! Reported: payload GB/s through both hops, one forwarded batch's latency, and the bytes
//! copied into bodies per payload byte (`fg_protocol::transport::body_bytes`).
//!
//! `cargo bench -p fg-benches --bench handoff` (`FG_BENCH_MB`, default 1024 per run).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, Float32Array, RecordBatch};
use arrow::buffer::{Buffer, ScalarBuffer};
use fg_benches::{RUNS, header, report_latency, report_rate};
use fg_protocol::transport::{Address, Listener, Peer, dial};
use fg_protocol::{Message, Resources};

fn hello(role: &str, host: &str) -> Message {
    Message::Hello {
        process: std::process::id().to_string(),
        role: role.into(),
        project: "bench".into(),
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: Resources::default(),
        transports: vec![],
        host: host.into(),
        labels: vec![],
        listen: None,
        token: None,
        code: Default::default(),
    }
}

/// Worker B: reads the first and last element of each body, answers with them.
fn reader(path: std::path::PathBuf) {
    Listener::unix(path)
        .unwrap()
        .serve(hello("worker", "h"), |incoming| async move {
            let (conn, h) = incoming.accept().await.unwrap();
            let (peer, mut incoming) = Peer::start(conn, h);
            while let Some(f) = incoming.recv().await {
                if let Message::Request { seq, .. } = f.message {
                    let b = f.body.expect("a body");
                    let x = b.column(0).as_any().downcast_ref::<Float32Array>().unwrap();
                    let ends = x.value(0) + x.value(x.len() - 1);
                    let _ = peer.reply(seq, Ok(serde_json::json!(ends))).await;
                }
            }
        });
}

/// Node N: forwards each body it gets to B (connected as host `to_host`) and answers.
fn node(path: std::path::PathBuf, b: std::path::PathBuf, to_host: &'static str) {
    Listener::unix(path)
        .unwrap()
        .serve(hello("node", "h"), move |incoming| {
            let b = b.clone();
            async move {
                let (conn, h) = incoming.accept().await.unwrap();
                let (to_b, _) = connect(&b, to_host).await;
                let (peer, mut incoming) = Peer::start(conn, h);
                while let Some(f) = incoming.recv().await {
                    if let Message::Request { seq, .. } = f.message {
                        let r = to_b
                            .call_frame("read", serde_json::Value::Null, f.body)
                            .await
                            .unwrap();
                        let Message::Reply { value, .. } = r.message else {
                            panic!()
                        };
                        let _ = peer.reply(seq, Ok(value)).await;
                    }
                }
            }
        });
}

async fn connect(path: &std::path::Path, host: &str) -> (Arc<Peer>, &'static str) {
    let (conn, h) = dial(
        &Address::Unix(path.to_path_buf()),
        hello("worker", host),
        None,
    )
    .await
    .unwrap();
    let kind = conn.kind.as_str();
    (Peer::start(conn, h).0, kind)
}

fn tensor(bytes: usize) -> (RecordBatch, Buffer) {
    let n = bytes / 4;
    let buf = Buffer::from_vec((0..n).map(|i| i as f32).collect::<Vec<f32>>());
    let x = Float32Array::new(ScalarBuffer::new(buf.clone(), 0, n), None);
    (
        RecordBatch::try_from_iter([("x", Arc::new(x) as ArrayRef)]).unwrap(),
        buf,
    )
}

fn main() {
    header("handoff");
    let mb: usize = std::env::var("FG_BENCH_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1024);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let shm = fg_protocol::transport::shm_dir();
    rt.block_on(async {
        for (variant, host) in [("shared", "h"), ("private", "h"), ("unix", "other-host")] {
            let (b_path, n_path) = (
                dir.path().join(format!("b-{variant}")),
                dir.path().join(format!("n-{variant}")),
            );
            reader(b_path.clone());
            node(n_path.clone(), b_path, host);
            let (to_n, kind) = connect(&n_path, host).await;
            for size in [1usize << 20, 64 << 20] {
                let (batch, buf) = tensor(size);
                // `shared`: the file holds A's bytes, as A's mapping of it would.
                let file = format!("fg-bench-handoff-{}-{size}", std::process::id());
                let _known = (variant == "shared").then(|| {
                    std::fs::write(shm.join(&file), buf.as_slice()).unwrap();
                    fg_protocol::transport::shareable::register(
                        buf.as_ptr() as usize,
                        buf.len(),
                        &file,
                        0,
                    )
                });
                let count = ((mb << 20) / size).max(4);
                let (copied0, _) = fg_protocol::transport::body_bytes();
                let mut rates = Vec::new();
                let mut lat = Vec::new();
                for _ in 0..RUNS {
                    let t = Instant::now();
                    for _ in 0..count {
                        let s = Instant::now();
                        to_n.call_frame("x", serde_json::Value::Null, Some(batch.clone()))
                            .await
                            .unwrap();
                        lat.push(s.elapsed().as_secs_f64() * 1e3);
                    }
                    rates.push((count * size) as f64 / t.elapsed().as_secs_f64() / 1e9);
                }
                let copied = (fg_protocol::transport::body_bytes().0 - copied0) as f64
                    / (RUNS * count * size) as f64;
                let what = format!("{variant} ({kind}): {} MB, A -> N -> B", size >> 20);
                report_rate("handoff", &what, "GB/s", rates);
                report_latency("handoff", &what, "ms", lat);
                if kind == "unix" {
                    println!("handoff    {what:<46} copied by the kernel at each hop (socket)");
                } else {
                    println!("handoff    {what:<46} copied {copied:>5.2} bytes per payload byte");
                }
                let _ = std::fs::remove_file(shm.join(&file));
            }
        }
    });
}
