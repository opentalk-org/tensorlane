//! FGP transports on one machine (checklist C-PERF-003) and the bytes a per-row batch puts
//! on the wire (C-PERF-013).
//!
//! - Bulk: batches of 8 and 64 MB sent as requests over the shared-memory arena and over
//!   the plain Unix socket; the receiver decodes each body (arrays point into the arena)
//!   and answers with an empty reply. Reported as payload GB/s.
//! - Small: 1-row batches as sequential request/reply round trips (messages/s and
//!   latency), and with 64 requests in flight.
//! - Copies: bytes the sender copied into shared-memory bodies per batch
//!   (`fg_protocol::transport::body_bytes`).
//! - Wire bytes: the `Batch` frame of a 1-column op over a 10-column table (the node sends
//!   `_id` plus the op's columns), per row, against that column's Arrow size.
//!
//! `cargo bench -p fg-benches --bench transport` (`FG_BENCH_MB`, default 1024 per run).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use fg_benches::{RUNS, header, report_latency, report_rate};
use fg_protocol::transport::{Address, Listener, Peer, dial};
use fg_protocol::{BatchMode, Frame, Message, Resources, encode_frame, ipc_bytes};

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

fn int_batch(bytes: usize) -> RecordBatch {
    let n = bytes / 8;
    RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(0..n as i64)) as ArrayRef,
    )])
    .unwrap()
}

/// A server that decodes every body and answers with an empty reply.
fn serve(path: std::path::PathBuf) {
    Listener::unix(path)
        .unwrap()
        .serve(hello("server", "h"), |incoming| async move {
            let (conn, h) = incoming.accept().await.unwrap();
            let (peer, mut incoming) = Peer::start(conn, h);
            while let Some(f) = incoming.recv().await {
                if let Message::Request { seq, .. } = f.message {
                    let rows = f.body.map_or(0, |b| b.num_rows());
                    let _ = peer.reply(seq, Ok(serde_json::json!(rows))).await;
                }
            }
        });
}

async fn client(path: &std::path::Path, host: &str) -> (Arc<Peer>, &'static str) {
    let (conn, h) = dial(
        &Address::Unix(path.to_path_buf()),
        hello("client", host),
        None,
    )
    .await
    .unwrap();
    let kind = conn.kind.as_str();
    (Peer::start(conn, h).0, kind)
}

fn wire_bytes() {
    let n = 100_000usize;
    let ids: Vec<String> = (0..n).map(|i| format!("{i:08}")).collect();
    let mut cols: Vec<(String, ArrayRef)> =
        vec![("_id".into(), Arc::new(StringArray::from(ids.clone())))];
    for c in 0..9 {
        cols.push((
            format!("c{c}"),
            Arc::new(Float64Array::from_iter_values((0..n).map(|i| i as f64))),
        ));
    }
    let table = RecordBatch::try_from_iter(cols.clone()).unwrap();
    let input = table.project(&[0, 1]).unwrap();
    let frame = Frame::with_body(
        Message::Batch {
            seq: 1,
            job: "job-0".into(),
            op: "f".into(),
            node: "n1".into(),
            mode: BatchMode::Rows,
            process: None,
            stream: None,
            feed: false,
        },
        fg_protocol::worker_body(&input),
    );
    let wire = encode_frame(&frame).unwrap().len() as f64 / n as f64;
    let column = table.column(1).get_array_memory_size() as f64 / n as f64;
    let id = table.column(0).get_array_memory_size() as f64 / n as f64;
    let whole = ipc_bytes(&table).unwrap().len() as f64 / n as f64;
    println!(
        "wire       Batch of 1 Float64 column of a 10-column table      {wire:>8.2} B/row   column {column:.2} B/row ({:.2}x), _id {id:.2} B/row (stays on the node), whole table {whole:.2} B/row",
        wire / column
    );
}

fn main() {
    header("transport");
    let mb: usize = std::env::var("FG_BENCH_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1024);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bench.sock");
    rt.block_on(async {
        serve(path.clone());
        // The same host id settles shared memory; another host id gets the plain socket.
        for host in ["h", "other-host"] {
            let (peer, kind) = client(&path, host).await;
            for size in [8usize << 20, 64 << 20] {
                let batch = int_batch(size);
                let count = (mb << 20) / size;
                let mut rates = Vec::new();
                let (copied0, named0) = fg_protocol::transport::body_bytes();
                for _ in 0..RUNS {
                    let t = Instant::now();
                    for _ in 0..count {
                        peer.call_frame("x", serde_json::Value::Null, Some(batch.clone()))
                            .await
                            .unwrap();
                    }
                    rates.push((count * size) as f64 / t.elapsed().as_secs_f64() / 1e9);
                }
                report_rate(
                    "transport",
                    &format!("{kind}: {} MB batches, {count} per run", size >> 20),
                    "GB/s",
                    rates,
                );
                if kind == "shm" {
                    // The batch is private memory: each buffer is copied once into the
                    // arena. Buffers already in shared memory are named, not copied
                    // (`handoff` bench).
                    let (copied, named) = fg_protocol::transport::body_bytes();
                    let batches = (RUNS * count) as f64;
                    println!(
                        "transport  {kind}: {} MB private batches: {:.0} bytes copied per batch ({:.2} per payload byte), {:.0} named",
                        size >> 20,
                        (copied - copied0) as f64 / batches,
                        (copied - copied0) as f64 / batches / size as f64,
                        (named - named0) as f64 / batches,
                    );
                }
            }
            let one = int_batch(8);
            let mut lat = Vec::new();
            let t = Instant::now();
            for _ in 0..20_000 {
                let s = Instant::now();
                peer.call_frame("x", serde_json::Value::Null, Some(one.clone()))
                    .await
                    .unwrap();
                lat.push(s.elapsed().as_secs_f64() * 1e6);
            }
            let rate = 20_000.0 / t.elapsed().as_secs_f64();
            println!(
                "transport  {kind}: 1-row round trips                         {rate:>12.0} msg/s"
            );
            report_latency("transport", &format!("{kind}: 1-row round trip"), "µs", lat);
            // Many requests in flight, as a node runtime keeps its workers busy.
            let mut rates = Vec::new();
            for _ in 0..RUNS {
                let t = Instant::now();
                let calls = (0..64).map(|_| {
                    let (peer, one) = (peer.clone(), one.clone());
                    tokio::spawn(async move {
                        for _ in 0..1000 {
                            peer.call_frame("x", serde_json::Value::Null, Some(one.clone()))
                                .await
                                .unwrap();
                        }
                    })
                });
                futures::future::join_all(calls).await;
                rates.push(64_000.0 / t.elapsed().as_secs_f64());
            }
            report_rate(
                "transport",
                &format!("{kind}: 1-row batches, 64 in flight"),
                "msg/s",
                rates,
            );
        }
    });
    wire_bytes();
}
