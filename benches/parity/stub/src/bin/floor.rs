//! Raw floor client: the fastest plain transfer of the same bytes, used as the goodput bar.
//! `floor --endpoint http://127.0.0.1:P --bucket B --op put|get --count N --size BYTES
//!  --conns C [--part BYTES] [--prefix P]`
//! Objects larger than `--part` move as concurrent multipart parts (PUT) or ranged GETs.
//! Prints one JSON line: elapsed seconds, payload bytes, goodput (bytes/s) and requests.
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;
use tokio::net::TcpStream;
use tokio::sync::Mutex;

#[derive(Clone)]
struct Args {
    host: String,
    bucket: String,
    op: String,
    count: usize,
    size: usize,
    conns: usize,
    part: usize,
    prefix: String,
}

fn args() -> Args {
    let mut a = Args {
        host: String::new(),
        bucket: String::new(),
        op: String::new(),
        count: 1,
        size: 0,
        conns: 1,
        part: 16 << 20,
        prefix: "floor".into(),
    };
    let mut it = std::env::args().skip(1);
    while let (Some(f), Some(v)) = (it.next(), it.next()) {
        match f.as_str() {
            "--endpoint" => a.host = v.trim_start_matches("http://").trim_end_matches('/').into(),
            "--bucket" => a.bucket = v,
            "--op" => a.op = v,
            "--count" => a.count = v.parse().expect("--count"),
            "--size" => a.size = v.parse().expect("--size"),
            "--conns" => a.conns = v.parse().expect("--conns"),
            "--part" => a.part = v.parse().expect("--part"),
            "--prefix" => a.prefix = v,
            _ => panic!("unknown flag {f}"),
        }
    }
    assert!(!a.host.is_empty() && !a.bucket.is_empty() && a.conns > 0 && a.part > 0, "missing flags");
    a
}

type Sender = http1::SendRequest<Full<Bytes>>;

async fn connect(host: &str) -> Sender {
    let stream = TcpStream::connect(host).await.expect("connect");
    stream.set_nodelay(true).unwrap();
    let (sender, conn) = http1::handshake(TokioIo::new(stream)).await.expect("handshake");
    tokio::spawn(conn);
    sender
}

/// One request on a pooled connection; returns (status, ETag header, body).
async fn send(pool: &Mutex<Vec<Sender>>, a: &Args, method: Method, path: String, range: Option<String>, body: Bytes) -> (u16, String, Bytes) {
    let mut sender = match pool.lock().await.pop() {
        Some(s) => s,
        None => connect(&a.host).await,
    };
    sender.ready().await.expect("connection ready");
    let mut req = Request::builder().method(method).uri(format!("http://{}{path}", a.host)).header("host", &a.host);
    if let Some(r) = range {
        req = req.header("range", r);
    }
    let response = sender.send_request(req.body(Full::new(body)).unwrap()).await.expect("request");
    let status = response.status().as_u16();
    let etag = response.headers().get("etag").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    let data = response.into_body().collect().await.expect("body").to_bytes();
    pool.lock().await.push(sender);
    (status, etag, data)
}

fn tag(xml: &[u8], name: &str) -> String {
    let s = String::from_utf8_lossy(xml);
    let open = format!("<{name}>");
    let start = s.find(&open).expect("xml tag") + open.len();
    s[start..start + s[start..].find('<').unwrap()].to_string()
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let a = Arc::new(args());
    let pool = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..a.conns {
        let s = connect(&a.host).await;
        pool.lock().await.push(s);
    }
    let payload = Bytes::from((0..a.size).map(|i| (i * 2_654_435_761usize >> 13) as u8).collect::<Vec<u8>>());
    let parts = a.size.div_ceil(a.part).max(1);
    // Work items: (object, part); parts are only used for objects larger than one part.
    let items: Vec<(usize, usize)> = (0..a.count).flat_map(|o| (0..parts).map(move |p| (o, p))).collect();
    let started = Instant::now();
    let uploads: Vec<String> = if a.op == "put" && parts > 1 {
        let mut ids = Vec::new();
        for o in 0..a.count {
            let path = format!("/{}/{}/{o}?uploads", a.bucket, a.prefix);
            let (_, _, body) = send(&pool, &a, Method::POST, path, None, Bytes::new()).await;
            ids.push(tag(&body, "UploadId"));
        }
        ids
    } else {
        Vec::new()
    };
    let (next, bytes, requests) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
    let etags = Arc::new(std::sync::Mutex::new(vec![String::new(); items.len()]));
    let (items, uploads, payload) = (Arc::new(items), Arc::new(uploads), payload);
    let workers: Vec<_> = (0..a.conns)
        .map(|_| {
            let (a, pool, next, bytes, requests) = (a.clone(), pool.clone(), next.clone(), bytes.clone(), requests.clone());
            let (items, uploads, payload, etags) = (items.clone(), uploads.clone(), payload.clone(), etags.clone());
            tokio::spawn(async move {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(&(o, p)) = items.get(i) else { break };
                    let (lo, hi) = if parts > 1 { (p * a.part, ((p + 1) * a.part).min(a.size)) } else { (0, a.size) };
                    let key = format!("/{}/{}/{o}", a.bucket, a.prefix);
                    let (status, etag, body) = match (a.op.as_str(), parts > 1) {
                        ("put", true) => {
                            let path = format!("{key}?partNumber={}&uploadId={}", p + 1, uploads[o]);
                            send(&pool, &a, Method::PUT, path, None, payload.slice(lo..hi)).await
                        }
                        ("put", false) => send(&pool, &a, Method::PUT, key, None, payload.clone()).await,
                        ("get", true) => send(&pool, &a, Method::GET, key, Some(format!("bytes={lo}-{}", hi - 1)), Bytes::new()).await,
                        _ => send(&pool, &a, Method::GET, key, None, Bytes::new()).await,
                    };
                    assert!(status < 300, "floor request failed with {status}");
                    if a.op == "get" {
                        assert_eq!(body.len(), hi - lo, "short read");
                    }
                    etags.lock().unwrap()[i] = etag;
                    bytes.fetch_add((hi - lo) as u64, Ordering::Relaxed);
                    requests.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for w in workers {
        w.await.expect("worker");
    }
    if a.op == "put" && parts > 1 {
        // Completion is part of the transfer: the object is not durable before it.
        let etags = etags.lock().unwrap().clone();
        for (o, id) in uploads.iter().enumerate() {
            let list: String = (0..parts)
                .map(|p| format!("<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>", p + 1, etags[o * parts + p]))
                .collect();
            let path = format!("/{}/{}/{o}?uploadId={id}", a.bucket, a.prefix);
            let xml = format!("<CompleteMultipartUpload>{list}</CompleteMultipartUpload>");
            let (status, _, _) = send(&pool, &a, Method::POST, path, None, Bytes::from(xml)).await;
            assert!(status < 300, "multipart completion failed with {status}");
            requests.fetch_add(1, Ordering::Relaxed);
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    let moved = bytes.load(Ordering::Relaxed);
    println!(
        "{}",
        serde_json::json!({"op": a.op, "count": a.count, "size": a.size, "conns": a.conns, "part": a.part,
            "elapsed": elapsed, "bytes": moved, "goodput": moved as f64 / elapsed, "requests": requests.load(Ordering::Relaxed)})
    );
}
