//! Links over TCP+TLS: streams lose nothing, and a blocked route falls back to the
//! coordinator relay.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
use fg_link::{Link, Listener, Stream, Tls, relay};
use fg_model::wire::Msg;
use rcgen::{CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use std::sync::Arc;

/// A CA, and certificates it signs for the listener (127.0.0.1) and for a client named `token`.
fn tls() -> (Tls, Tls) {
    let mut ca = CertificateParams::new(vec![]).unwrap();
    ca.is_ca = IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
    let issue = |san: &str, cn: &str| {
        let mut p = CertificateParams::new(vec![san.to_owned()]).unwrap();
        p.distinguished_name.push(DnType::CommonName, cn);
        let key = KeyPair::generate().unwrap();
        let cert = p.signed_by(&key, &ca).unwrap();
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    };
    let ((cert, key), (ccert, ckey)) = (issue("127.0.0.1", "server"), issue("client", "token"));
    let ca = ca.pem().into_bytes();
    let server = Tls { ca: ca.clone(), cert, key, remote: false, token: None };
    (server, Tls { ca, cert: ccert, key: ckey, remote: false, token: None })
}

fn batch(values: impl IntoIterator<Item = i64>) -> Msg {
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(values));
    Msg::Batch(RecordBatch::try_from_iter([("x", x)]).unwrap())
}

async fn values(s: &Stream) -> Vec<i64> {
    let mut out = vec![];
    while let Some(Msg::Batch(b)) = s.recv().await.unwrap() {
        out.extend(b.column(0).as_primitive::<Int64Type>().values().iter());
    }
    out
}

/// A dialed link and the listener's end of it.
async fn connect() -> (Link, Link) {
    let (server, client) = tls();
    let listener = Listener::bind_tcp("127.0.0.1:0", server).await.unwrap();
    let addr = listener.addr();
    let (dialed, accepted) = tokio::join!(Link::dial_tcp(&addr, client), listener.accept());
    (dialed.unwrap(), accepted.unwrap())
}

#[tokio::test]
async fn tls_stream_loses_nothing_when_its_end_arrives_first() {
    let (a, b) = connect().await;
    assert_eq!(b.peer().token.as_deref(), Some("token"), "the client certificate names the peer");
    let tx = a.open("edge/t").await.unwrap();
    let rows = 0..20_000;
    let send = async {
        for chunk in rows.clone().collect::<Vec<_>>().chunks(10) {
            tx.send(batch(chunk.iter().copied())).await.unwrap();
        }
        tx.close().await;
    };
    let receive = async { values(&b.accept().await.unwrap()).await };
    let ((), got) = tokio::join!(send, receive);
    assert_eq!(got, rows.collect::<Vec<_>>(), "every row once, in order, before the end");
}

#[tokio::test]
async fn messages_larger_than_a_chunk_cross_the_stripes_whole() {
    let (a, b) = connect().await;
    let tx = a.open("rpc/big").await.unwrap();
    let parts = || (0..6).map(|i| (i << 20..(i << 20) + (1 << 18)).collect::<Vec<i64>>());
    let send = async {
        for part in parts() {
            tx.send(batch(part)).await.unwrap(); // 2 MiB: eight chunks
        }
        tx.close().await;
    };
    let receive = async { values(&b.accept().await.unwrap()).await };
    let ((), got) = tokio::join!(send, receive);
    assert_eq!(got, parts().flatten().collect::<Vec<_>>(), "every byte once, in order");
}

#[tokio::test]
async fn dial_falls_back_to_relay() {
    // The node's port is closed to the client; the coordinator links reach both.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = closed.local_addr().unwrap().to_string();
    drop(closed);
    assert!(Link::dial_tcp(&addr, tls().1).await.is_err(), "no direct route");
    let ((client, coord_c), (coord_n, node)) = tokio::join!(connect(), connect());
    let tx = client.open("actor/a/1").await.unwrap();
    let relayed = async {
        let from_client = coord_c.accept().await.unwrap();
        let to_node = coord_n.open(from_client.name()).await.unwrap();
        relay(from_client, to_node).await
    };
    let serve = async {
        let s = node.accept().await.unwrap();
        assert_eq!(s.name(), "actor/a/1");
        let got = values(&s).await;
        s.send(batch(got.iter().map(|x| x * 2))).await.unwrap();
        s.close().await;
    };
    let call = async {
        for i in 0..3 {
            tx.send(batch([i])).await.unwrap();
        }
        tx.close().await;
        values(&tx).await
    };
    let (relayed, (), doubled) = tokio::join!(relayed, serve, call);
    relayed.unwrap();
    assert_eq!(doubled, [0, 2, 4], "the same messages, close and order through the relay");
}

#[tokio::test]
async fn peer_token_is_the_certificate_else_the_hello() {
    let (server, client) = tls();
    let listener = Listener::bind_tcp("127.0.0.1:0", server).await.unwrap();
    let addr = listener.addr();
    let bare = Tls { cert: vec![], key: vec![], ..client.clone() };
    for (tls, token, cert) in [
        (client, Some("token"), Some("token")),
        (Tls { token: Some("tok-1.secret".into()), ..bare.clone() }, Some("tok-1.secret"), None),
        (bare, None, None),
    ] {
        let (_dialed, accepted) = tokio::join!(Link::dial_tcp(&addr, tls), listener.accept());
        let peer = accepted.unwrap().peer();
        assert_eq!(
            (peer.token.as_deref(), peer.cert.as_deref()),
            (token, cert),
            "a hello's token is no cert"
        );
    }
}
