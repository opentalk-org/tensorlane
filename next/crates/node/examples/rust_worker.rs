//! A worker written in Rust (design §3.8: a worker is any process speaking FGP). It serves
//! the per-row op `double` (x → 2x) for the worker named in `FG_WORKER_NAME`.
//!
//! The client defines the op by its signature only, with a Python stub of the same name:
//!
//! ```text
//! def double(x: int) -> int: ...          # served by the Rust worker
//! double = fg.op(double)
//! p.worker("rust", ops=[double])
//! ```
//!
//! and this process is started by hand on a node's machine (`FG_NODE_SOCKET`,
//! `FG_PROJECT`, `FG_WORKER_NAME=rust`). Its `Hello` names the ops it serves and the
//! version of the code serving them: here a hash of this source file and the workspace
//! `Cargo.lock`, so editing the source or a dependency changes the op's key and its cells
//! recompute. Ops a process names in `Hello` go to such processes only.
//!
//! `cargo run -p fg-node --example rust_worker`

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use fg_protocol::transport::{Address, Lane, Peer, dial};
use fg_protocol::{BatchMode, Frame, Message, PROTOCOL, Resources};

const SOURCE: &str = include_str!("rust_worker.rs");
const LOCK: &str = include_str!("../../../Cargo.lock");

fn code_version() -> String {
    let mut h = blake3::Hasher::new();
    h.update(SOURCE.as_bytes());
    h.update(LOCK.as_bytes());
    h.finalize().to_hex().to_string()
}

fn double(input: &RecordBatch) -> Result<RecordBatch, String> {
    let x = input
        .column_by_name("x")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .ok_or("double needs an int64 column x")?;
    let out: Int64Array = x.iter().map(|v| v.map(|v| 2 * v)).collect();
    RecordBatch::try_from_iter([("value", Arc::new(out) as ArrayRef)]).map_err(|e| e.to_string())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let env = |k: &str| std::env::var(k).map_err(|_| format!("{k} is not set"));
    let socket = env("FG_NODE_SOCKET")?;
    let worker = env("FG_WORKER_NAME")?;
    let host = std::env::var("FG_HOST_ID").unwrap_or_else(|_| "local".into());
    let name = format!("{worker}@{host}:{}", std::process::id());
    let hello = Message::Hello {
        process: std::process::id().to_string(),
        role: "worker".into(),
        project: env("FG_PROJECT")?,
        worker: Some(worker),
        ops: vec!["double".into()],
        language: "rust".into(),
        resources: Resources::default(),
        transports: vec![],
        host,
        labels: vec![],
        listen: None,
        token: std::env::var("FG_WORKER_TOKEN").ok(),
        code: BTreeMap::from([("double".to_string(), code_version())]),
        graphs: vec![],
        protocol: PROTOCOL,
        process_start: 0,
        leases: vec![],
        session: None,
        bulk: false,
    };
    let (conn, h) = dial(&Address::Unix(socket.into()), hello, None).await?;
    let (peer, mut incoming) = Peer::start(vec![conn], h);
    while let Some(f) = incoming.recv().await {
        let Message::Batch {
            seq,
            mode: BatchMode::Rows,
            ..
        } = f.message
        else {
            continue;
        };
        let reply = match f
            .body
            .as_ref()
            .ok_or("a Batch without rows".to_string())
            .and_then(double)
        {
            Ok(values) => Frame::with_body(
                Message::Result {
                    seq,
                    errors: vec![],
                    worker: name.clone(),
                    seconds: None,
                    gpu_seconds: None,
                },
                values,
            ),
            Err(message) => Frame::new(Message::Error {
                seq,
                kind: "Worker".into(),
                message,
                ids: None,
            }),
        };
        peer.send(reply, Lane::Path, None).await?;
    }
    Ok(())
}
