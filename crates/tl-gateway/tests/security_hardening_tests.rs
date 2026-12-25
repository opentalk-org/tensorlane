//! Security hardening regression tests for `pgwire`:
//! - TLS downgrade rejection (plaintext Startup rejected with 28000 when TLS is configured)
//! - Immediate token revocation on already-open connections (28P01)
//! - Cross-connection shared `max_concurrent_queries` semaphore (57014)
//! - Cross-connection shared sliding-window `max_qps` enforcement (53300)

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::{BufMut, BytesMut};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tl_api::TelemetryReport;
use tl_core::{Error, Map, Result};
use tl_gateway::{
    Quotas,
    BoxFuture, GatewayBackend, GatewaySession, PgWireConfig, parse_database_target, serve_pgwire,
};
use tl_run::StoreId;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const TEST_CERT_PEM: &[u8] = b"-----BEGIN CERTIFICATE-----\n\
MIIBPjCB8aADAgECAhRsuheOTIUuPa/eb4Ei91DeWtgl7jAFBgMrZXAwFDESMBAG\n\
A1UEAwwJbG9jYWxob3N0MCAXDTI2MTIyMTAzNDgyN1oYDzIxMjYxMTI3MDM0ODI3\n\
WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwKjAFBgMrZXADIQAZTVJIwzB5X0ovvbm+\n\
y3CyZOipvkIvSck00tngzDrWnKNTMFEwHQYDVR0OBBYEFI1Hnr+2PLXcgog4maN5\n\
/YlApnXvMB8GA1UdIwQYMBaAFI1Hnr+2PLXcgog4maN5/YlApnXvMA8GA1UdEwEB\n\
/wQFMAMBAf8wBQYDK2VwA0EAT2rZfe96QLerdzqEfFX9FQOJ+Mt2lp0xX5wCK1Pi\n\
cgohGPZErn1KUm8ZBaZXx1QoQiy8K37chESHDN6t2SV7Aw==\n\
-----END CERTIFICATE-----\n";

const TEST_KEY_PEM: &[u8] = b"-----BEGIN PRIVATE KEY-----\n\
MC4CAQAwBQYDK2VwBCIEIGH9m5o/oGX2kyrZPZ6gGChBKBtmEoTfnLd67hvx3d7U\n\
-----END PRIVATE KEY-----\n";

struct HardeningBackend {
    revoked: AtomicBool,
}

impl HardeningBackend {
    fn new() -> Self {
        Self { revoked: AtomicBool::new(false) }
    }
}

impl GatewayBackend for HardeningBackend {
    fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        let (project, branch) = parse_database_target(database)?;
        if project != "demo" {
            return Err(Error::NotFound(format!("unknown database '{project}'")));
        }
        match token {
            "revocable-tok" => {
                if self.revoked.load(Ordering::SeqCst) {
                    return Err(Error::PermissionDenied("revoked".into()));
                }
                Ok(GatewaySession {
                    principal: "revocable".into(),
                    project,
                    branch,
                    pinned_commit: None,
                    allowed_tables: None,
                    scope: tl_run::Scope::everything(),
                    quotas: Quotas::default(),
                })
            }
            "conc-limited-tok" => Ok(GatewaySession {
                principal: "conc".into(),
                project,
                branch,
                pinned_commit: None,
                allowed_tables: None,
                scope: tl_run::Scope::everything(),
                quotas: Quotas {
                    max_concurrent_queries: 1,
                    query_timeout_ms: 1_000,
                    ..Default::default()
                },
            }),
            "qps-limited-tok" => Ok(GatewaySession {
                principal: "qps".into(),
                project,
                branch,
                pinned_commit: None,
                allowed_tables: None,
                scope: tl_run::Scope::everything(),
                quotas: Quotas { max_qps: 2, ..Default::default() },
            }),
            _ => Err(Error::PermissionDenied("invalid password".into())),
        }
    }

    fn is_valid(&self, token: &str) -> bool {
        match token {
            "revocable-tok" => !self.revoked.load(Ordering::SeqCst),
            "conc-limited-tok" | "qps-limited-tok" => true,
            _ => false,
        }
    }

    fn execute_sql<'a>(
        &'a self,
        _session: &'a GatewaySession,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            if sql.contains("slow_hold") {
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
            Ok(vec![batch])
        })
    }

    fn telemetry<'a>(&'a self, _token: Option<&'a str>) -> BoxFuture<'a, Result<TelemetryReport>> {
        Box::pin(async {
            Ok(TelemetryReport {
                store: StoreId("store-1".into()),
                owner_term: 1,
                active_runs: 0,
                active_queries: 0,
                total_commits: 0,
                last_commit_age_s: 0,
                cache_hits: 0,
                cache_misses: 0,
                gc_reclaimed_bytes: 0,
                pending_uploads: 0,
                services: Vec::new(),
                recent_loop_metrics: Vec::new(),
            })
        })
    }
}

async fn write_startup(stream: &mut TcpStream, user: &str, database: &str) {
    let mut body = BytesMut::new();
    body.put_u32(196_608);
    for (k, v) in [("user", user), ("database", database)] {
        body.put_slice(k.as_bytes());
        body.put_u8(0);
        body.put_slice(v.as_bytes());
        body.put_u8(0);
    }
    body.put_u8(0);
    let mut pkt = BytesMut::new();
    pkt.put_u32((body.len() + 4) as u32);
    pkt.put_slice(&body);
    stream.write_all(&pkt).await.unwrap();
}

async fn write_tagged(stream: &mut TcpStream, tag: u8, payload: &[u8]) {
    let mut buf = BytesMut::new();
    buf.put_u8(tag);
    buf.put_u32((payload.len() + 4) as u32);
    buf.put_slice(payload);
    stream.write_all(&buf).await.unwrap();
}

async fn read_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await.unwrap();
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len - 4];
    if !body.is_empty() {
        stream.read_exact(&mut body).await.unwrap();
    }
    (tag, body)
}

fn parse_error_fields(body: &[u8]) -> Map<char, String> {
    let mut out = Map::new();
    let mut i = 0;
    while i < body.len() && body[i] != 0 {
        let code = body[i] as char;
        i += 1;
        let end = body[i..].iter().position(|&b| b == 0).unwrap();
        out.insert(code, std::str::from_utf8(&body[i..i + end]).unwrap().to_owned());
        i += end + 1;
    }
    out
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    loop {
        let (tag, body) = read_frame(stream).await;
        let done = tag == b'Z';
        frames.push((tag, body));
        if done {
            break;
        }
    }
    frames
}

async fn authenticate(addr: SocketAddr, database: &str, password: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    write_startup(&mut stream, "tester", database).await;
    let (tag, body) = read_frame(&mut stream).await;
    assert_eq!((tag, body.as_slice()), (b'R', &3u32.to_be_bytes()[..]));
    let mut pw = password.as_bytes().to_vec();
    pw.push(0);
    write_tagged(&mut stream, b'p', &pw).await;
    let ready = read_until_ready(&mut stream).await;
    assert_eq!(ready[0], (b'R', 0u32.to_be_bytes().to_vec()));
    stream
}

#[tokio::test]
async fn tls_enabled_rejects_plaintext_startup_downgrade() {
    let acceptor = tl_net::tls_identity(TEST_CERT_PEM, TEST_KEY_PEM.to_vec()).unwrap();
    let backend = Arc::new(HardeningBackend::new());
    let server = serve_pgwire(
        "127.0.0.1:0".parse().unwrap(),
        Some(acceptor),
        backend,
        PgWireConfig::default(),
    )
    .await
    .unwrap();

    // Send plaintext Startup directly (bypassing SSLRequest).
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    write_startup(&mut stream, "alice", "demo").await;

    // Must immediately receive ErrorResponse('E') with SQLSTATE 28000 (NOT 'R' password challenge).
    let (tag, body) = read_frame(&mut stream).await;
    assert_eq!(tag, b'E', "expected ErrorResponse rejecting plaintext startup");
    let fields = parse_error_fields(&body);
    assert_eq!(fields.get(&'C').map(String::as_str), Some("28000"));
    assert!(
        fields.get(&'M').is_some_and(|m| m.contains("SSL connection required")),
        "unexpected error message: {fields:?}"
    );
    let mut eof = [0u8; 1];
    assert_eq!(stream.read(&mut eof).await.unwrap(), 0, "server must close plaintext connection");

    server.shutdown().await;
}

#[tokio::test]
async fn revoked_token_fails_immediately_on_already_open_connection() {
    let backend = Arc::new(HardeningBackend::new());
    let server = serve_pgwire("127.0.0.1:0".parse().unwrap(), None, backend.clone(), PgWireConfig::default())
        .await
        .unwrap();

    let mut conn = authenticate(server.local_addr(), "demo", "revocable-tok").await;

    // Query 1 succeeds before revocation.
    write_tagged(&mut conn, b'Q', b"SELECT 1\0").await;
    let ok = read_until_ready(&mut conn).await;
    assert_eq!(ok[0].0, b'T');

    // Revoke token while connection stays open.
    backend.revoked.store(true, Ordering::SeqCst);

    // Query 2 on the SAME already-open TCP connection fails with 28P01 and disconnects.
    write_tagged(&mut conn, b'Q', b"SELECT 1\0").await;
    let err_frames = read_until_ready(&mut conn).await;
    assert_eq!(err_frames[0].0, b'E');
    assert_eq!(parse_error_fields(&err_frames[0].1).get(&'C').map(String::as_str), Some("28P01"));
    let mut eof = [0u8; 1];
    assert_eq!(conn.read(&mut eof).await.unwrap(), 0);

    server.shutdown().await;
}

#[tokio::test]
async fn shared_per_token_concurrency_and_qps_enforced_across_connections() {
    let backend = Arc::new(HardeningBackend::new());
    let server = serve_pgwire("127.0.0.1:0".parse().unwrap(), None, backend, PgWireConfig::default())
        .await
        .unwrap();

    // 1. Cross-connection concurrency limit (max_concurrent_queries = 1):
    // Connection 1 holds the single token permit while running `slow_hold`;
    // Connection 2 MUST be rejected immediately with 53300, then succeed after c1 completes.
    let mut c1 = authenticate(server.local_addr(), "demo", "conc-limited-tok").await;
    let mut c2 = authenticate(server.local_addr(), "demo", "conc-limited-tok").await;

    write_tagged(&mut c1, b'Q', b"SELECT * FROM slow_hold\0").await;
    tokio::time::sleep(Duration::from_millis(40)).await;
    write_tagged(&mut c2, b'Q', b"SELECT 1\0").await;

    let c2_frames = read_until_ready(&mut c2).await;
    assert_eq!(c2_frames[0].0, b'E');
    assert_eq!(parse_error_fields(&c2_frames[0].1).get(&'C').map(String::as_str), Some("53300"));

    // Connection 1 completes cleanly and releases the shared permit.
    let c1_frames = read_until_ready(&mut c1).await;
    assert_eq!(c1_frames[0].0, b'T');

    // Now Connection 2 acquires the released permit and succeeds.
    write_tagged(&mut c2, b'Q', b"SELECT 1\0").await;
    let c2_after = read_until_ready(&mut c2).await;
    assert_eq!(c2_after[0].0, b'T');

    write_tagged(&mut c1, b'X', &[]).await;
    write_tagged(&mut c2, b'X', &[]).await;

    // 2. Cross-connection QPS limit (max_qps = 2): 1 on q1 + 1 on q2 succeed, 3rd fails with 53300.
    let mut q1 = authenticate(server.local_addr(), "demo", "qps-limited-tok").await;
    let mut q2 = authenticate(server.local_addr(), "demo", "qps-limited-tok").await;

    write_tagged(&mut q1, b'Q', b"SELECT 1\0").await;
    assert_eq!(read_until_ready(&mut q1).await[0].0, b'T');

    write_tagged(&mut q2, b'Q', b"SELECT 1\0").await;
    assert_eq!(read_until_ready(&mut q2).await[0].0, b'T');

    write_tagged(&mut q1, b'Q', b"SELECT 1\0").await;
    let limited = read_until_ready(&mut q1).await;
    assert_eq!(limited[0].0, b'E');
    assert_eq!(parse_error_fields(&limited[0].1).get(&'C').map(String::as_str), Some("53300"));

    write_tagged(&mut q1, b'X', &[]).await;
    write_tagged(&mut q2, b'X', &[]).await;
    server.shutdown().await;
}
