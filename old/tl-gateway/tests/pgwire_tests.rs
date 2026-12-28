//! End-to-end PostgreSQL wire protocol v3 tests over real TCP sockets.

use arrow_array::{
    BinaryArray, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::{BufMut, BytesMut};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tl_api::TelemetryReport;
use tl_core::{Error, Map, Result, Set};
use tl_gateway::{
    BoxFuture, GatewayBackend, GatewaySession, PgWireConfig, Quotas, parse_database_target, serve_pgwire,
};
use tl_run::StoreId;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

struct TestBackend {
    executed_queries: AtomicUsize,
}

impl TestBackend {
    fn new() -> Self {
        Self { executed_queries: AtomicUsize::new(0) }
    }
}

impl GatewayBackend for TestBackend {
    fn authorize(&self, token: &str, database: &str) -> Result<GatewaySession> {
        let (project, branch) = parse_database_target(database)?;
        if project != "demo" {
            return Err(Error::NotFound(format!("unknown database '{project}'")));
        }
        match token {
            "owner-secret" => Ok(GatewaySession {
                principal: "owner".into(),
                project,
                branch,
                pinned_commit: None,
                allowed_tables: None,
                scope: tl_run::Scope::everything(),
                quotas: Quotas { query_timeout_ms: 150, max_query_rows: 100, ..Default::default() },
            }),
            "scoped-share-token" => Ok(GatewaySession {
                principal: "share-reader".into(),
                project,
                branch,
                pinned_commit: Some("commit-001".into()),
                allowed_tables: Some(Set::from(["file.tlane:orders".to_owned()])),
                scope: tl_run::Scope::everything(),
                quotas: Quotas { query_timeout_ms: 500, max_query_rows: 2, ..Default::default() },
            }),
            "row-capped-token" => Ok(GatewaySession {
                principal: "capped".into(),
                project,
                branch,
                pinned_commit: None,
                allowed_tables: None,
                scope: tl_run::Scope::everything(),
                quotas: Quotas { query_timeout_ms: 500, max_query_rows: 2, ..Default::default() },
            }),
            _ => Err(Error::PermissionDenied("invalid password".into())),
        }
    }

    fn is_valid(&self, token: &str) -> bool {
        matches!(token, "owner-secret" | "scoped-share-token" | "row-capped-token")
    }

    fn execute_sql<'a>(
        &'a self,
        session: &'a GatewaySession,
        sql: &'a str,
    ) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(async move {
            self.executed_queries.fetch_add(1, Ordering::SeqCst);
            if sql.contains("slow_table") {
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
            if sql.contains("big_table") {
                let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
                let batch =
                    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5]))])
                        .unwrap();
                return Ok(vec![batch]);
            }
            let schema = Arc::new(Schema::new(vec![
                Field::new("ok", DataType::Boolean, false),
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Float64, false),
                Field::new("branch", DataType::Utf8, false),
                Field::new("note", DataType::Utf8, true),
                Field::new("raw", DataType::Binary, false),
                Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(BooleanArray::from(vec![true, false])),
                    Arc::new(Int64Array::from(vec![42, 99])),
                    Arc::new(Float64Array::from(vec![1.5, 2.25])),
                    Arc::new(StringArray::from(vec![session.branch.as_str(), session.branch.as_str()])),
                    Arc::new(StringArray::from(vec![Some("hello"), None])),
                    Arc::new(BinaryArray::from_vec(vec![b"\xde\xad\xbe\xef", b"\x00\xff"])),
                    Arc::new(TimestampMicrosecondArray::from(vec![0, 1_000_000])),
                ],
            )
            .unwrap();
            Ok(vec![batch])
        })
    }

    fn telemetry<'a>(&'a self, _token: Option<&'a str>) -> BoxFuture<'a, Result<TelemetryReport>> {
        Box::pin(async move {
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

async fn write_ssl_request(stream: &mut TcpStream) {
    let mut buf = BytesMut::new();
    buf.put_u32(8);
    buf.put_u32(80_877_103);
    stream.write_all(&buf).await.unwrap();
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
        let val = std::str::from_utf8(&body[i..i + end]).unwrap().to_owned();
        out.insert(code, val);
        i += end + 1;
    }
    out
}

fn parse_row_desc(body: &[u8]) -> Vec<(String, u32)> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut i = 2;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = body[i..].iter().position(|&b| b == 0).unwrap();
        let name = std::str::from_utf8(&body[i..i + nul]).unwrap().to_owned();
        i += nul + 1 + 4 + 2; // name\0 + table_oid + attr_num
        let oid = u32::from_be_bytes([body[i], body[i + 1], body[i + 2], body[i + 3]]);
        i += 4 + 2 + 4 + 2; // oid + typlen + typmod + fmt
        cols.push((name, oid));
    }
    cols
}

fn parse_data_row(body: &[u8]) -> Vec<Option<String>> {
    let count = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut i = 2;
    let mut cells = Vec::with_capacity(count);
    for _ in 0..count {
        let len = i32::from_be_bytes([body[i], body[i + 1], body[i + 2], body[i + 3]]);
        i += 4;
        if len < 0 {
            cells.push(None);
        } else {
            let n = len as usize;
            let s = std::str::from_utf8(&body[i..i + n]).unwrap().to_owned();
            i += n;
            cells.push(Some(s));
        }
    }
    cells
}

async fn authenticate(addr: SocketAddr, database: &str, password: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    write_startup(&mut stream, "tester", database).await;
    let (tag, body) = read_frame(&mut stream).await;
    assert_eq!(tag, b'R');
    assert_eq!(body, 3u32.to_be_bytes());
    let mut pw = password.as_bytes().to_vec();
    pw.push(0);
    write_tagged(&mut stream, b'p', &pw).await;
    stream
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

#[tokio::test]
async fn pgwire_select_types_probes_and_ssl_decline() {
    let backend = Arc::new(TestBackend::new());
    let server = serve_pgwire("127.0.0.1:0".parse().unwrap(), None, backend.clone(), PgWireConfig::default())
        .await
        .unwrap();

    // 1. SSLRequest when TLS is disabled returns 'N', then normal startup proceeds.
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    write_ssl_request(&mut stream).await;
    let mut ssl_reply = [0u8; 1];
    stream.read_exact(&mut ssl_reply).await.unwrap();
    assert_eq!(ssl_reply[0], b'N');

    write_startup(&mut stream, "alice", "demo@exp/v2").await;
    let (tag, body) = read_frame(&mut stream).await;
    assert_eq!((tag, body.as_slice()), (b'R', &3u32.to_be_bytes()[..]));
    write_tagged(&mut stream, b'p', b"owner-secret\0").await;

    let startup_frames = read_until_ready(&mut stream).await;
    assert_eq!(startup_frames[0], (b'R', 0u32.to_be_bytes().to_vec()));
    assert!(startup_frames.iter().any(|(t, _)| *t == b'S'));
    assert!(startup_frames.iter().any(|(t, _)| *t == b'K'));
    assert_eq!(startup_frames.last().unwrap(), &(b'Z', vec![b'I']));

    // 2. Probe query does NOT call backend.
    write_tagged(&mut stream, b'Q', b"SHOW server_version\0").await;
    let probe = read_until_ready(&mut stream).await;
    assert_eq!(backend.executed_queries.load(Ordering::SeqCst), 0);
    assert_eq!(probe[0].0, b'T');
    assert_eq!(parse_data_row(&probe[1].1), vec![Some("16.0 (Tensorlane)".into())]);

    // 3. Valid SELECT returns exact Arrow schema OIDs + typed rows + NULL + bytea hex.
    write_tagged(&mut stream, b'Q', b"SELECT * FROM \"file.tlane:orders\"\0").await;
    let frames = read_until_ready(&mut stream).await;
    assert_eq!(backend.executed_queries.load(Ordering::SeqCst), 1);
    assert_eq!(frames[0].0, b'T');
    assert_eq!(
        parse_row_desc(&frames[0].1),
        vec![
            ("ok".into(), 16),
            ("id".into(), 20),
            ("score".into(), 701),
            ("branch".into(), 25),
            ("note".into(), 25),
            ("raw".into(), 17),
            ("ts".into(), 1114),
        ]
    );
    assert_eq!(
        parse_data_row(&frames[1].1),
        vec![
            Some("true".into()),
            Some("42".into()),
            Some("1.5".into()),
            Some("exp/v2".into()),
            Some("hello".into()),
            Some("\\xdeadbeef".into()),
            Some("1970-01-01T00:00:00".into()),
        ]
    );
    assert_eq!(parse_data_row(&frames[2].1)[4], None);
    assert_eq!(parse_data_row(&frames[2].1)[5], Some("\\x00ff".into()));
    assert_eq!(frames[3], (b'C', b"SELECT 2\0".to_vec()));
    assert_eq!(frames[4], (b'Z', vec![b'I']));

    write_tagged(&mut stream, b'X', &[]).await;
    server.shutdown().await;
}

#[tokio::test]
async fn pgwire_rejects_bad_auth_writes_ungranted_tables_and_timeouts() {
    let backend = Arc::new(TestBackend::new());
    let server = serve_pgwire("127.0.0.1:0".parse().unwrap(), None, backend.clone(), PgWireConfig::default())
        .await
        .unwrap();

    // 1. Invalid password -> 28P01 and server closes connection.
    let mut bad = authenticate(server.local_addr(), "demo", "wrong-token").await;
    let (tag, body) = read_frame(&mut bad).await;
    assert_eq!(tag, b'E');
    assert_eq!(parse_error_fields(&body).get(&'C').map(String::as_str), Some("28P01"));
    let mut eof = [0u8; 1];
    assert_eq!(bad.read(&mut eof).await.unwrap(), 0);

    // 2. Scoped share token: DDL/DML -> 25006, ungranted table -> 42501, row cap -> 54000.
    let mut scoped = authenticate(server.local_addr(), "demo", "scoped-share-token").await;
    let _ = read_until_ready(&mut scoped).await;

    for write_sql in ["INSERT INTO t VALUES (1)\0", "DROP TABLE orders\0", "SELECT 1; DROP TABLE x\0"] {
        write_tagged(&mut scoped, b'Q', write_sql.as_bytes()).await;
        let frames = read_until_ready(&mut scoped).await;
        assert_eq!(frames[0].0, b'E');
        assert_eq!(parse_error_fields(&frames[0].1).get(&'C').map(String::as_str), Some("25006"));
    }
    assert_eq!(backend.executed_queries.load(Ordering::SeqCst), 0);

    write_tagged(&mut scoped, b'Q', b"SELECT * FROM \"file.tlane:private_keys\"\0").await;
    let denied = read_until_ready(&mut scoped).await;
    assert_eq!(denied[0].0, b'E');
    assert_eq!(parse_error_fields(&denied[0].1).get(&'C').map(String::as_str), Some("42501"));
    assert_eq!(backend.executed_queries.load(Ordering::SeqCst), 0);

    // Granted table succeeds.
    write_tagged(&mut scoped, b'Q', b"SELECT * FROM \"file.tlane:orders\"\0").await;
    let ok = read_until_ready(&mut scoped).await;
    assert_eq!(ok[0].0, b'T');
    assert_eq!(backend.executed_queries.load(Ordering::SeqCst), 1);
    write_tagged(&mut scoped, b'X', &[]).await;

    // 3. Owner token: timeout -> 57014, connection stays alive for next query.
    let mut owner = authenticate(server.local_addr(), "demo", "owner-secret").await;
    let _ = read_until_ready(&mut owner).await;
    write_tagged(&mut owner, b'Q', b"SELECT * FROM slow_table\0").await;
    let timed = read_until_ready(&mut owner).await;
    assert_eq!(timed[0].0, b'E');
    assert_eq!(parse_error_fields(&timed[0].1).get(&'C').map(String::as_str), Some("57014"));

    // Subsequent query on same connection still succeeds.
    write_tagged(&mut owner, b'Q', b"SELECT 1\0").await;
    let after = read_until_ready(&mut owner).await;
    assert_eq!(after[0].0, b'T');
    write_tagged(&mut owner, b'X', &[]).await;

    // 4. Row budget exceeded (max_query_rows=2, big_table returns 5 rows) -> 54000.
    let mut capped = authenticate(server.local_addr(), "demo", "row-capped-token").await;
    let _ = read_until_ready(&mut capped).await;
    write_tagged(&mut capped, b'Q', b"SELECT * FROM big_table\0").await;
    let capped_err = read_until_ready(&mut capped).await;
    assert_eq!(capped_err[0].0, b'E');
    assert_eq!(parse_error_fields(&capped_err[0].1).get(&'C').map(String::as_str), Some("54000"));
    write_tagged(&mut capped, b'X', &[]).await;

    server.shutdown().await;
}
