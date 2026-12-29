//! Queries over PostgreSQL wire protocol v3.
use tl_core::Set;
use tl_gateway::{GatewaySession, Quotas};

use crate::support::scripted::Scripted;
use crate::support::session;
use crate::support::wire::{Client, SSL_REQUEST, columns, row, sqlstate};

fn limited(query_timeout_ms: u64, max_query_rows: u64) -> GatewaySession {
    let quotas = Quotas { query_timeout_ms, max_query_rows, ..Default::default() };
    GatewaySession { quotas, ..session() }
}

#[tokio::test]
async fn select_types_probes_and_ssl_decline() {
    let backend = Scripted::with([("owner-secret", limited(150, 100))]);
    let server = backend.serve().await;

    // Without TLS, the server says so and goes on.
    let mut client = Client::connect(server.local_addr()).await;
    assert_eq!(client.request(SSL_REQUEST).await, b'N');
    client.log_in("demo@exp/v2", "owner-secret").await;
    let greeting = client.reply().await;
    assert_eq!(greeting[0], (b'R', 0u32.to_be_bytes().to_vec()));
    assert!(greeting.iter().any(|(tag, _)| *tag == b'S'));
    assert!(greeting.iter().any(|(tag, _)| *tag == b'K'));
    assert_eq!(greeting.last().unwrap(), &(b'Z', vec![b'I']));

    // The gateway answers questions about the server itself.
    let probe = client.query("SHOW server_version").await;
    assert_eq!(columns(&probe[0]), [("server_version".into(), 25)]);
    assert_eq!(row(&probe[1]), [Some("16.0 (Tensorlane)".into())]);
    assert_eq!(client.query(" -- nothing").await, [(b'I', vec![]), (b'Z', vec![b'I'])]);
    assert_eq!(backend.executed(), 0);

    let frames = client.query("SELECT * FROM \"file.tlane:orders\"").await;
    assert_eq!(backend.executed(), 1);
    let types =
        [("ok", 16), ("id", 20), ("score", 701), ("branch", 25), ("note", 25), ("raw", 17), ("ts", 1114)];
    assert_eq!(columns(&frames[0]), types.map(|(name, oid)| (name.to_owned(), oid)));
    let first = ["true", "42", "1.5", "exp/v2", "hello", "\\xdeadbeef", "1970-01-01T00:00:00"];
    assert_eq!(row(&frames[1]), first.map(|cell| Some(cell.to_owned())));
    let second = row(&frames[2]);
    assert_eq!((&second[4], second[5].as_deref()), (&None, Some("\\x00ff")));
    assert_eq!(frames[3..], [(b'C', b"SELECT 2\0".to_vec()), (b'Z', vec![b'I'])]);

    client.send(b'X', &[]).await;
    assert!(client.closed().await);
    server.shutdown().await;
}

#[tokio::test]
async fn rejects_bad_auth_writes_ungranted_tables_and_timeouts() {
    let share = GatewaySession {
        pinned_commit: Some("0123456789abcdef".repeat(4)),
        allowed_tables: Some(Set::from(["file.tlane:orders".to_owned()])),
        ..limited(500, 2)
    };
    let backend = Scripted::with([
        ("owner-secret", limited(150, 100)),
        ("scoped-share-token", share),
        ("row-capped-token", limited(500, 2)),
    ]);
    let server = backend.serve().await;
    let addr = server.local_addr();

    for (database, password, state) in [
        ("demo", "wrong-token", "28P01"),
        ("other", "owner-secret", "3D000"),
        ("demo@", "owner-secret", "42601"),
    ] {
        let mut client = Client::knock(addr, database, password).await;
        assert_eq!(sqlstate(&client.frame().await), state, "{database}");
        assert!(client.closed().await);
    }

    let mut scoped = Client::sign_in(addr, "demo", "scoped-share-token").await;
    for write in ["INSERT INTO t VALUES (1)", "DROP TABLE orders", "SELECT 1; DROP TABLE x"] {
        assert_eq!(scoped.refused(write).await, "25006", "{write}");
    }
    assert_eq!(scoped.refused("SELECT * FROM \"file.tlane:private_keys\"").await, "42501");
    assert_eq!(scoped.refused("SELECT 1 FROM").await, "42601");
    assert_eq!(backend.executed(), 0);
    assert_eq!(scoped.query("SELECT * FROM \"file.tlane:orders\"").await[0].0, b'T');
    assert_eq!(backend.executed(), 1);

    // The connection survives a query that takes too long.
    let mut owner = Client::sign_in(addr, "demo", "owner-secret").await;
    assert_eq!(owner.refused("SELECT * FROM slow_table").await, "57014");
    assert_eq!(owner.query("SELECT 1").await[0].0, b'T');

    let mut capped = Client::sign_in(addr, "demo", "row-capped-token").await;
    assert_eq!(capped.refused("SELECT * FROM big_table").await, "54000");
    server.shutdown().await;
}

#[tokio::test]
async fn a_backend_gets_the_statement_that_was_checked() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.query("EXPLAIN (FORMAT JSON) SELECT x FROM \"a.tlane:t\"").await;
    assert_eq!(backend.last(), "EXPLAIN SELECT x FROM \"a.tlane:t\"");
    server.shutdown().await;
}

#[tokio::test]
async fn text_that_is_larger_than_its_budget_fails_after_whole_rows() {
    let limit = 2 << 20;
    let quotas = Quotas { max_query_bytes: limit, ..Default::default() };
    let backend = Scripted::with([("owner", GatewaySession { quotas, ..session() })]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    // 8 MB of text from 150 KB of Arrow.
    let frames = client.query("SELECT * FROM wide_table").await;
    let [description, rows @ .., failure, ready] = &frames[..] else { panic!("{}", frames.len()) };
    assert_eq!((columns(description).len(), sqlstate(failure).as_str(), ready.0), (100, "54000", b'Z'));
    assert!(rows.iter().all(|frame| row(frame) == vec![Some("true".to_owned()); 100]));
    let sent: usize = rows.iter().map(|(_, body)| body.len() + 5).sum();
    assert!(!rows.is_empty() && sent as u64 <= limit, "{sent}");
    assert_eq!(client.query("SELECT 1").await[0].0, b'T');
    server.shutdown().await;
}
