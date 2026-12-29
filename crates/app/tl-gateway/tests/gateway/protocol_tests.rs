//! Messages that are out of place, malformed or beyond what the server speaks.
use std::time::Duration;

use tl_gateway::{PgWireConfig, serve_pgwire};
use tokio::io::AsyncWriteExt;

use crate::support::scripted::Scripted;
use crate::support::wire::{Client, GSS_ENCRYPTION_REQUEST, SSL_REQUEST, error, sqlstate};
use crate::support::{anywhere, session};

#[tokio::test]
async fn extended_queries_fail_once_until_the_client_syncs() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "owner").await;
    for (tag, body) in [(b'P', &b"\0SELECT 1\0\0\0"[..]), (b'B', b"\0\0\0\0\0\0\0\0"), (b'E', b"\0\0\0\0\0")]
    {
        client.send(tag, body).await;
    }
    client.send(b'S', &[]).await;
    let reply = client.reply().await;
    assert_eq!((reply.len(), sqlstate(&reply[0]).as_str()), (2, "0A000"));
    assert_eq!(client.query("SELECT 1").await[0].0, b'T');

    // Without a Sync, a simple query still gets its answer.
    client.send(b'P', b"\0SELECT 1\0\0\0").await;
    client.send(b'Q', b"SELECT 1\0").await;
    let reply = client.reply().await;
    assert_eq!((sqlstate(&reply[0]).as_str(), reply[1].0), ("0A000", b'T'));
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
    assert_eq!(backend.executed(), 0);
    server.shutdown().await;
}

#[tokio::test]
async fn zero_bytes_never_break_a_message() {
    let backend = Scripted::with([("owner", session())]);
    let server = backend.serve().await;
    let mut client = Client::knock(server.local_addr(), "demo", "owner").await;
    let greeting = client.reply().await;
    assert!(greeting.contains(&(b'K', vec![0; 8])), "the client learns nothing about the process");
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
