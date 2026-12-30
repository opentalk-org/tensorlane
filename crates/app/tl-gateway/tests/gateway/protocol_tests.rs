//! Messages that are out of place, malformed or beyond what the server speaks.
use std::net::SocketAddr;
use std::time::Duration;

use tl_gateway::{PgWireConfig, serve_pgwire};
use tokio::io::AsyncWriteExt;

use crate::support::scripted::Scripted;
use crate::support::wire::{
    CANCEL_REQUEST, Client, GSS_ENCRYPTION_REQUEST, SSL_REQUEST, error, sqlstate, tags,
};
use crate::support::{anywhere, session};

/// Ask to cancel what a connection runs. The server only closes.
async fn cancel(addr: SocketAddr, key: &[u8]) {
    let mut client = Client::connect(addr).await;
    let request = [&16u32.to_be_bytes()[..], &CANCEL_REQUEST.to_be_bytes(), key].concat();
    client.io.write_all(&request).await.unwrap();
    assert!(client.closed().await);
}

#[tokio::test]
async fn a_client_cancels_its_own_query_only() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let addr = server.local_addr();
    let mut keys = Vec::new();
    let mut clients = Vec::new();
    for _ in 0..2 {
        let mut client = Client::knock(addr, "demo", "owner").await;
        let greeting = client.reply().await;
        keys.push(greeting.into_iter().find(|(tag, _)| *tag == b'K').unwrap().1);
        clients.push(client);
    }
    let [one, two] = &mut clients[..] else { unreachable!() };
    assert!(keys[0][..4] != keys[1][..4] && keys.iter().all(|key| key.len() == 8 && key[4..] != [0; 4]));

    // One that comes while nothing runs does not hit the next query.
    cancel(addr, &keys[0]).await;
    one.send(b'Q', b"SELECT * FROM slow_table\0").await;
    two.parse("", "SELECT * FROM slow_table", &[]).await;
    two.bind("", "", false, &[]).await;
    two.execute("", 0).await;
    two.send(b'S', &[]).await;
    backend.reached(2).await;
    let mut wrong = keys[0].clone();
    wrong[7] ^= 1;
    cancel(addr, &wrong).await;
    cancel(addr, &keys[0]).await;
    let failure = one.reply().await;
    let fields = error(&failure[0]);
    assert_eq!((tags(&failure).as_str(), fields[&'C'].as_str()), ("EZ", "57014"));
    assert!(fields[&'M'].contains("user request"), "{fields:?}");
    assert_eq!(one.query("SELECT 1").await[0].0, b'T');

    // The other one still runs, and is cancelled the same way.
    cancel(addr, &keys[1]).await;
    let failure = two.reply().await;
    assert_eq!((tags(&failure).as_str(), sqlstate(&failure[2]).as_str()), ("12EZ", "57014"));
    // The key of a connection that is gone means nothing.
    clients.clear();
    cancel(addr, &keys[0]).await;
    server.shutdown().await;
}

#[tokio::test]
async fn a_query_can_be_cancelled_when_all_places_are_taken() {
    let config = PgWireConfig { max_connections: 1, ..Default::default() };
    let backend = Scripted::with([("owner", session())]);
    let server = serve_pgwire(anywhere(), None, backend.clone(), config).await.unwrap();
    let addr = server.local_addr();
    let mut only = Client::knock(addr, "demo", "owner").await;
    let key = only.reply().await.into_iter().find(|(tag, _)| *tag == b'K').unwrap().1;
    only.send(b'Q', b"SELECT * FROM slow_table\0").await;
    backend.reached(1).await;
    // Some that say nothing do not matter, and one more client is told why it has to wait.
    let _silent = [Client::connect(addr).await, Client::connect(addr).await];
    let mut second = Client::connect(addr).await;
    second.startup("demo").await;
    assert_eq!(sqlstate(&second.frame().await), "53300");
    assert!(second.closed().await);
    cancel(addr, &key).await;
    assert_eq!(sqlstate(&only.reply().await[0]), "57014");
    assert_eq!(tags(&only.query("SELECT 1").await), "TDDCZ");
    server.shutdown().await;
}

#[tokio::test]
async fn declines_both_kinds_of_encryption_before_the_startup() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::connect(server.local_addr()).await;
    assert_eq!(client.request(GSS_ENCRYPTION_REQUEST).await, b'N');
    assert_eq!(client.request(SSL_REQUEST).await, b'N');
    client.log_in("demo", "owner").await;
    assert_eq!(client.reply().await[0].0, b'R');
    server.shutdown().await;
}

#[tokio::test]
async fn closes_on_malformed_and_unknown_startups() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    // Lengths that are too small or too large, and a parameter without an end.
    let mut malformed = vec![
        vec![0, 0, 0, 4],
        vec![0x7f, 0xff, 0xff, 0xff],
        vec![0, 0, 0, 12, 0, 3, 0, 0, b'u', b's', b'e', b'r'],
        // No end of the list, and something after it.
        b"\0\0\0\x0f\0\x03\0\0user\0a\0".to_vec(),
        b"\0\0\0\x12\0\x03\0\0user\0a\0\0b\0".to_vec(),
    ];
    // Requests to encrypt or to cancel have one length only.
    for (code, length) in [(SSL_REQUEST, 12), (GSS_ENCRYPTION_REQUEST, 12), (SSL_REQUEST - 1, 8)] {
        let mut request = [u32::to_be_bytes(length), code.to_be_bytes()].concat();
        request.resize(length as usize, 0);
        malformed.push(request);
    }
    for bytes in &malformed {
        let mut client = Client::connect(server.local_addr()).await;
        client.io.write_all(bytes).await.unwrap();
        assert!(client.closed().await);
    }
    let mut client = Client::connect(server.local_addr()).await;
    client.io.write_all(&[0, 0, 0, 8, 0, 2, 0, 0]).await.unwrap();
    assert_eq!(sqlstate(&client.frame().await), "0A000");
    assert!(client.closed().await);

    // A message that is larger than the server takes, and a query that hides text after a zero byte.
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.io.write_all(&[b'Q', 0x7f, 0xff, 0xff, 0xff]).await.unwrap();
    assert!(client.closed().await);
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.send(b'Q', b"SELECT 1\0; DROP TABLE x\0").await;
    assert!(client.closed().await);
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    client.send(b'Q', b"SELECT 1").await;
    assert!(client.closed().await);
    // Extended messages that end too early, go on after their end, or have an unknown format or target.
    for (tag, body) in [
        (b'P', &b"\0SELECT 1\0\0\x01"[..]),
        (b'P', b"\0SELECT 1\0\0\0\0"),
        (b'B', b"\0\0\0\x01\0\x02\0\0\0\0"),
        (b'B', b"\0\0\0\0\0\x01\0\0\0\x09a\0\0"),
        (b'D', b"X\0"),
        (b'E', b"\0\0"),
        (b'H', b"\0"),
    ] {
        let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
        client.send(tag, body).await;
        assert!(client.closed().await, "{body:?}");
    }
    assert_eq!(backend.executed(), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn zero_bytes_never_break_a_message() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::knock(server.local_addr(), "demo", "owner").await;
    client.reply().await;
    client.send(0, &[]).await;
    let unknown = error(&client.reply().await[0]);
    assert_eq!((unknown[&'C'].as_str(), unknown[&'M'].contains("0x00")), ("0A000", true), "{unknown:?}");
    let named = client.query("SELECT * FROM odd_name").await;
    assert_eq!((named.len(), sqlstate(&named[0]).as_str()), (2, "42601"));
    server.shutdown().await;
}

#[tokio::test]
async fn limits_connections_and_silence() {
    let config = PgWireConfig {
        max_connections: 1,
        handshake_timeout: Duration::from_millis(100),
        idle_timeout: Duration::from_millis(200),
    };
    let backend = Scripted::with([("owner", session())]);
    let server = serve_pgwire(anywhere(), None, backend, config).await.unwrap();
    let mut silent = Client::connect(server.local_addr()).await;
    let mut second = Client::connect(server.local_addr()).await;
    assert!(second.closed().await);
    assert!(silent.closed().await);
    // Its place is free again.
    let mut idle = Client::sign_in(server.local_addr(), "demo", "owner").await;
    assert!(idle.closed().await);
    server.shutdown().await;
}
