//! What drivers send around their queries: transactions, settings and several statements at once.
use tl_gateway::{GatewaySession, Quotas};

use crate::support::scripted::Scripted;
use crate::support::session;
use crate::support::wire::{Client, Frame, sqlstate, tags};

/// Whether the client is in a transaction, as the last frame says.
fn status(frames: &[Frame]) -> char {
    let (tag, body) = frames.last().unwrap();
    assert_eq!((*tag, body.len()), (b'Z', 1));
    body[0] as char
}

/// What each CommandComplete says.
fn done(frames: &[Frame]) -> Vec<String> {
    let done = frames.iter().filter(|(tag, _)| *tag == b'C');
    done.map(|(_, body)| String::from_utf8(body[..body.len() - 1].to_vec()).unwrap()).collect()
}

#[tokio::test]
async fn drivers_set_up_a_session_and_begin_a_transaction() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    // The same as DuckDB sends for each transaction with this level.
    let sql =
        "SET statement_timeout=0;\nBEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY;\nSELECT 1;\n";
    let reply = client.query(sql).await;
    assert_eq!((tags(&reply).as_str(), status(&reply)), ("CCTDDCZ", 'T'));
    assert_eq!(done(&reply), ["SET", "BEGIN", "SELECT 2"]);
    assert_eq!(client.query("SHOW transaction_isolation").await[1].1, b"\0\x01\0\0\0\x0eread committed");
    // An error leaves the transaction as it is.
    let reply = client.query("SELECT 1 FROM").await;
    assert_eq!((sqlstate(&reply[0]).as_str(), status(&reply)), ("42601", 'T'));

    // A portal lives until the end of the transaction.
    client.parse("s", "SELECT * FROM big_table", &[]).await;
    client.bind("p", "s", false, &[]).await;
    client.execute("p", 2).await;
    assert_eq!(tags(&client.sync().await), "12DDsZ");
    client.query("SELECT 1").await;
    client.execute("p", 0).await;
    assert_eq!(tags(&client.sync().await), "DDDCZ");
    let reply = client.query("COMMIT").await;
    assert_eq!((done(&reply), status(&reply)), (vec!["COMMIT".to_owned()], 'I'));
    client.execute("p", 0).await;
    assert_eq!(sqlstate(&client.sync().await[0]), "34000");

    // The same as prepared statements, which begin only when they are executed.
    client.parse("b", "BEGIN READ ONLY", &[]).await;
    client.target(b'D', 'S', "b").await;
    client.bind("", "b", false, &[]).await;
    client.target(b'D', 'P', "").await;
    let reply = client.sync().await;
    assert_eq!((tags(&reply).as_str(), status(&reply)), ("1tn2nZ", 'I'));
    client.bind("", "b", false, &[]).await;
    client.execute("", 0).await;
    let reply = client.sync().await;
    assert_eq!((done(&reply), status(&reply)), (vec!["BEGIN".to_owned()], 'T'));

    let reply = client.query("ROLLBACK; DISCARD ALL").await;
    assert_eq!((done(&reply), status(&reply)), (vec!["ROLLBACK".to_owned(), "DISCARD ALL".into()], 'I'));
    client.bind("", "s", false, &[]).await;
    assert_eq!(sqlstate(&client.sync().await[0]), "26000", "nothing is prepared any more");
    server.shutdown().await;
}

#[tokio::test]
async fn several_statements_run_only_if_all_are_allowed() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    for sql in
        ["SELECT 1; DROP TABLE x", "BEGIN; INSERT INTO t VALUES (1); COMMIT", "SELECT 1; BEGIN READ WRITE"]
    {
        let reply = client.query(sql).await;
        assert_eq!((tags(&reply).as_str(), sqlstate(&reply[0]).as_str()), ("EZ", "25006"), "{sql}");
        assert_eq!(status(&reply), 'I', "{sql}");
    }
    assert_eq!(backend.executed(), 0);
    assert_eq!(tags(&client.query(" ; ;; -- nothing").await), "IZ");
    // The first failure ends the query.
    let reply = client.query("SELECT 1; SELECT * FROM odd_name; SELECT 2").await;
    assert_eq!((tags(&reply).as_str(), backend.executed()), ("TDDCEZ", 2));
    // A prepared statement is only one.
    client.parse("", "SELECT 1; SELECT 2", &[]).await;
    assert_eq!(sqlstate(&client.sync().await[0]), "25006");

    server.shutdown().await;
}

#[tokio::test]
async fn a_transaction_promises_no_snapshot() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    for level in ["REPEATABLE READ", "SERIALIZABLE"] {
        let reply = client.query(&format!("BEGIN ISOLATION LEVEL {level} READ ONLY; SELECT 1")).await;
        assert_eq!((tags(&reply).as_str(), sqlstate(&reply[0]).as_str()), ("EZ", "0A000"), "{level}");
        assert_eq!(status(&reply), 'I', "{level}");
    }
    assert_eq!(backend.executed(), 0);
    for begin in ["BEGIN", "BEGIN READ ONLY", "START TRANSACTION ISOLATION LEVEL READ COMMITTED"] {
        assert_eq!(status(&client.query(begin).await), 'T', "{begin}");
        assert_eq!(status(&client.query("COMMIT").await), 'I', "{begin}");
    }
    server.shutdown().await;
}

#[tokio::test]
async fn each_statement_counts_when_it_runs() {
    let quotas = Quotas { max_qps: 4, ..Default::default() };
    let backend = Scripted::with([("owner", GatewaySession { quotas, ..session() })]);
    let server = backend.serve().await;
    let mut long = Client::sign_in(server.local_addr(), "demo", "owner").await;
    let mut other = Client::sign_in(server.local_addr(), "demo", "owner").await;
    let sql = format!("SELECT * FROM slow_table; {}", "SET a = 1; ".repeat(5));
    long.send(b'Q', format!("{sql}\0").as_bytes()).await;
    backend.reached(1).await;
    // Only the statement that runs counts so far, so there is room for three more.
    for _ in 0..3 {
        assert_eq!(tags(&other.query("SELECT 1").await), "TDDCZ");
    }
    backend.release();
    // The five that are left are more than any second allows, however long the first one took.
    let reply = long.reply().await;
    assert_eq!(sqlstate(&reply[reply.len() - 2]), "53300");
    assert_eq!(done(&reply)[0], "SELECT 2");
    assert!(done(&reply).len() < 6, "{:?}", done(&reply));
    server.shutdown().await;
}

#[tokio::test]
async fn a_token_that_is_revoked_stops_the_statements_that_are_left() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.send(b'Q', b"SELECT * FROM slow_table; SELECT 2\0").await;
    backend.reached(1).await;
    backend.revoke("owner");
    backend.release();
    let reply = client.reply().await;
    assert_eq!((tags(&reply).as_str(), sqlstate(&reply[4]).as_str()), ("TDDCEZ", "28P01"));
    assert!(client.closed().await);
    assert_eq!(backend.executed(), 1);
    server.shutdown().await;
}
