//! Encryption, revoked tokens, and limits that all connections of a token share.
use std::sync::Arc;

use tl_gateway::{GatewaySession, PgWireConfig, Quotas, TlsAcceptor, serve_pgwire};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};

use crate::support::scripted::Scripted;
use crate::support::wire::{Client, SSL_REQUEST, error, sqlstate};
use crate::support::{anywhere, eventually, session};

fn limited(quotas: Quotas) -> GatewaySession {
    GatewaySession { quotas, ..session() }
}

/// Both ends of TLS for `localhost`.
fn tls() -> (TlsAcceptor, TlsConnector) {
    let identity = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let certificate = identity.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    #[expect(deprecated, reason = "post-quantum key exchange needs aws-lc-rs, which is not a dependency")]
    let provider = Arc::new(ring::default_provider());
    let mut roots = RootCertStore::empty();
    roots.add(certificate.clone()).unwrap();
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate], key.into())
        .unwrap();
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server).into(), Arc::new(client).into())
}

#[tokio::test]
async fn tls_refuses_plaintext_and_serves_encrypted_clients() {
    let (acceptor, connector) = tls();
    let backend = Scripted::with([("owner", session())]);
    let server = serve_pgwire(anywhere(), Some(acceptor), backend, PgWireConfig::default()).await.unwrap();

    // No password is asked for on a connection that anyone can read.
    let mut plain = Client::connect(server.local_addr()).await;
    plain.startup("demo").await;
    let refusal = error(&plain.frame().await);
    assert_eq!(refusal[&'C'], "28000");
    assert!(refusal[&'M'].contains("SSL connection required"), "{refusal:?}");
    assert!(plain.closed().await);

    let mut client = Client::connect(server.local_addr()).await;
    assert_eq!(client.request(SSL_REQUEST).await, b'S');
    let io = connector.connect("localhost".try_into().unwrap(), client.io).await.unwrap();
    let mut client = Client { io };
    client.log_in("demo", "owner").await;
    assert_eq!(client.reply().await[0], (b'R', 0u32.to_be_bytes().to_vec()));
    assert_eq!(client.query("SELECT 1").await[0].0, b'T');
    server.shutdown().await;
}

#[tokio::test]
async fn revoked_token_fails_immediately_on_already_open_connection() {
    let backend = Scripted::with([("revocable", session())]);
    let server = backend.serve().await;
    let mut client = Client::sign_in(server.local_addr(), "demo", "revocable").await;
    assert_eq!(client.query("SELECT 1").await[0].0, b'T');
    backend.revoke("revocable");
    assert_eq!(client.refused("SELECT 1").await, "28P01");
    assert!(client.closed().await);
    assert_eq!(backend.executed(), 1);
    server.shutdown().await;
}

#[tokio::test]
async fn connections_of_a_token_share_its_concurrent_queries() {
    let one = Quotas { max_concurrent_queries: 1, query_timeout_ms: 30_000, ..Default::default() };
    let unlimited = Quotas { max_concurrent_queries: 0, ..one.clone() };
    let backend = Scripted::with([("one", limited(one)), ("unlimited", limited(unlimited))]);
    let server = backend.serve().await;
    let addr = server.local_addr();

    let mut first = Client::sign_in(addr, "demo", "one").await;
    let mut second = Client::sign_in(addr, "demo", "one").await;
    first.send(b'Q', b"SELECT * FROM slow_table\0").await;
    backend.reached(1).await;
    assert_eq!(second.refused("SELECT 1").await, "53300");
    backend.release();
    assert_eq!(first.reply().await[0].0, b'T');
    assert_eq!(second.query("SELECT 1").await[0].0, b'T');

    let mut first = Client::sign_in(addr, "demo", "unlimited").await;
    let mut second = Client::sign_in(addr, "demo", "unlimited").await;
    first.send(b'Q', b"SELECT * FROM slow_table\0").await;
    backend.reached(3).await;
    assert_eq!(second.query("SELECT 1").await[0].0, b'T');
    backend.release();
    assert_eq!(first.reply().await[0].0, b'T');
    server.shutdown().await;
}

#[tokio::test]
async fn connections_of_a_token_share_its_query_rate() {
    let quotas = Quotas { max_qps: 2, ..Default::default() };
    let backend = Scripted::with([("two", limited(quotas))]);
    let server = backend.serve().await;
    let addr = server.local_addr();
    let mut first = Client::sign_in(addr, "demo", "two").await;
    let mut second = Client::sign_in(addr, "demo", "two").await;
    // Questions that the gateway answers itself count too, and even text that is no SQL.
    assert_eq!(first.query("SELECT version()").await[0].0, b'T');
    assert_eq!(second.query("").await[0].0, b'I');
    for sql in ["SELECT 1", "SHOW server_version", "", "SELECT 'open"] {
        assert_eq!(first.refused(sql).await, "53300", "{sql}");
    }

    // Connecting again does not help.
    drop((first, second));
    let mut third = Client::sign_in(addr, "demo", "two").await;
    assert_eq!(sqlstate(&third.query("SELECT 1").await[0]), "53300");
    eventually("query of the next second", async || third.query("SELECT 1").await[0].0 == b'T').await;
    server.shutdown().await;
}
