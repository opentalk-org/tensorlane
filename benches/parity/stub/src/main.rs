//! `parity-stub --addr 127.0.0.1:0 --control <unix socket> [--threads N] [--bucket NAME]...`
//!
//! Serves the S3 subset on `addr` (printing `listening <addr>` once bound) and a line-oriented
//! JSON control protocol on a Unix socket, which is never shaped by the benchmark network:
//! `{"cmd":"cut"}` returns and clears the request records; `{"cmd":"clear"}` drops all
//! objects; `{"cmd":"faults", ...}` sets faults; `{"cmd":"stats"}` reports stored bytes and
//! pending multipart uploads.
mod arena;
mod faults;
mod record;
mod s3;
mod store;
mod wire;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener};

struct Args {
    addr: String,
    control: String,
    threads: usize,
    buckets: Vec<String>,
}

fn args() -> Result<Args, String> {
    let mut a = Args { addr: "127.0.0.1:0".into(), control: String::new(), threads: 2, buckets: vec![] };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let value = it.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--addr" => a.addr = value,
            "--control" => a.control = value,
            "--threads" => a.threads = value.parse().map_err(|_| "bad --threads")?,
            "--bucket" => a.buckets.push(value),
            _ => return Err(format!("unknown flag {flag}")),
        }
    }
    if a.control.is_empty() {
        return Err("--control is required".into());
    }
    Ok(a)
}

fn command(state: &s3::State, line: &str) -> Value {
    let request: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return json!({"error": e.to_string()}),
    };
    match request.get("cmd").and_then(Value::as_str) {
        Some("cut") => {
            let records = std::mem::take(&mut *state.log.lock().unwrap());
            json!({"records": records.iter().map(record::Record::json).collect::<Vec<_>>()})
        }
        Some("clear") => {
            state.store.clear();
            json!({"ok": true})
        }
        // Drops objects a finished baseline trial wrote, so repeated large trials
        // do not accumulate in memory. Never used on Tensorlane's objects.
        Some("delete") => {
            let (Some(bucket), Some(keys)) =
                (request.get("bucket").and_then(Value::as_str), request.get("keys").and_then(Value::as_array))
            else {
                return json!({"error": "delete needs bucket and keys"});
            };
            let removed = keys.iter().filter_map(Value::as_str).filter(|k| state.store.delete(bucket, k)).count();
            json!({"ok": true, "removed": removed})
        }
        Some("faults") => match state.faults.set(&request) {
            Ok(()) => json!({"ok": true}),
            Err(e) => json!({"error": e}),
        },
        Some("stats") => json!({
            "bytes": state.store.bytes(),
            "uploads": state.store.pending_uploads(),
            "held": state.faults.held.load(std::sync::atomic::Ordering::SeqCst),
        }),
        _ => json!({"error": "unknown cmd"}),
    }
}

async fn control(state: Arc<s3::State>, path: String) -> std::io::Result<()> {
    let _ = std::fs::remove_file(&path);
    let listener = UnixListener::bind(&path)?;
    loop {
        let (stream, _) = listener.accept().await?;
        let state = state.clone();
        tokio::spawn(async move {
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let mut reply = command(&state, &line).to_string();
                reply.push('\n');
                if write.write_all(reply.as_bytes()).await.is_err() {
                    break;
                }
            }
        });
    }
}

fn main() {
    let a = match args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("parity-stub: {e}");
            std::process::exit(2);
        }
    };
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(a.threads).enable_all().build();
    if let Err(e) = runtime.expect("tokio runtime").block_on(serve(a)) {
        eprintln!("parity-stub: {e}");
        std::process::exit(1);
    }
}

async fn serve(a: Args) -> std::io::Result<()> {
    let state = Arc::new(s3::State { store: Default::default(), faults: Default::default(), log: Default::default() });
    for b in &a.buckets {
        state.store.create_bucket(b);
    }
    let listener = TcpListener::bind(&a.addr).await?;
    tokio::spawn(control(state.clone(), a.control.clone()));
    println!("listening {}", listener.local_addr()?);
    let conns = AtomicU64::new(0);
    loop {
        let (stream, _) = listener.accept().await?;
        stream.set_nodelay(true)?;
        let conn = conns.fetch_add(1, Ordering::Relaxed) + 1;
        let state = state.clone();
        tokio::spawn(async move {
            let service = service_fn(move |req| s3::handle(state.clone(), conn, req));
            // Errors are client hangups or injected resets; the request record already exists.
            let _ = http1::Builder::new().keep_alive(true).serve_connection(TokioIo::new(stream), service).await;
        });
    }
}
