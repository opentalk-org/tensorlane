//! Every transport carries the same frames; the transport is settled at `Hello`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use fg_protocol::transport::tls::{
    Authority, ClientAuth, client_config, local_names, server_config,
};
use fg_protocol::transport::{Address, Listener, Peer, TransportKind, dial, dial_through};
use fg_protocol::{Frame, Message, Resources};

fn hello(role: &str, host: &str) -> Message {
    Message::Hello {
        process: std::process::id().to_string(),
        role: role.into(),
        project: "p".into(),
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: Resources::default(),
        transports: vec![],
        host: host.into(),
        labels: vec![],
        listen: None,
        token: None,
        code: Default::default(),
    }
}

fn batch(n: i64) -> RecordBatch {
    RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap()
}

/// An echo server: replies to each `Request` with its body.
fn echo(listener: Listener, host: &str) {
    listener.serve(hello("server", host), |incoming| async move {
        let (conn, peer_hello) = incoming.accept().await.unwrap();
        let (peer, mut incoming) = Peer::start(conn, peer_hello);
        while let Some(f) = incoming.recv().await {
            if let Message::Request { seq, .. } = f.message {
                let kind = peer.kind.as_str();
                peer.reply_frame(seq, Ok((serde_json::json!(kind), f.body)))
                    .await
                    .unwrap();
            }
        }
    });
}

async fn round_trip(
    addr: &Address,
    host: &str,
    tls: Option<Arc<rustls::ClientConfig>>,
    n: i64,
) -> String {
    let (conn, server_hello) = dial(addr, hello("client", host), tls).await.unwrap();
    let kind = conn.kind;
    let (peer, _incoming) = Peer::start(conn, server_hello);
    let reply = peer
        .call_frame("echo", serde_json::Value::Null, Some(batch(n)))
        .await
        .unwrap();
    assert_eq!(reply.body.unwrap(), batch(n));
    let Message::Reply { value, .. } = reply.message else {
        panic!()
    };
    assert_eq!(value.as_str().unwrap(), kind.as_str(), "both ends agree");
    kind.as_str().to_string()
}

#[tokio::test]
async fn unix_socket_settles_shm_on_one_host_and_unix_across_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.sock");
    echo(Listener::unix(path.clone()).unwrap(), "h1");
    let addr = Address::Unix(path);
    // A large body goes through a /dev/shm segment, a small one inline.
    assert_eq!(round_trip(&addr, "h1", None, 1_000_000).await, "shm");
    assert_eq!(round_trip(&addr, "h1", None, 3).await, "shm");
    // Different host ids never use shared memory, whatever the socket.
    assert_eq!(round_trip(&addr, "h2", None, 1_000_000).await, "unix");
}

#[tokio::test]
async fn a_socket_path_longer_than_sun_path_listens_and_dials() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d".repeat(120)).join("s.sock");
    echo(Listener::unix(path.clone()).unwrap(), "h1");
    assert!(path.exists(), "the socket is where its address says");
    assert_eq!(round_trip(&Address::Unix(path), "h1", None, 3).await, "shm");
}

#[tokio::test]
async fn tcp_uses_tls_and_refuses_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::load_or_create(dir.path()).unwrap();
    let id = ca.issue("server", &local_names(&[])).unwrap();
    let l = Listener::tcp("127.0.0.1:0", server_config(&id, ClientAuth::None).unwrap())
        .await
        .unwrap();
    let addr = l.address("127.0.0.1").unwrap();
    echo(l, "h1");
    let tls = client_config(&ca.cert_pem, None).unwrap();
    assert_eq!(round_trip(&addr, "h1", Some(tls), 100_000).await, "tcp");

    // Plaintext FGP on the TLS port gets no Hello back.
    let Address::Tcp { port, .. } = addr else {
        panic!()
    };
    let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let bytes = fg_protocol::encode_frame(&Frame::new(hello("client", "h1"))).unwrap();
    let _ = s.write_all(&bytes).await;
    let mut buf = [0u8; 64];
    let n = s.read(&mut buf).await.unwrap_or(0);
    assert!(
        n == 0 || buf[0] == 0x15,
        "TLS alert or close, never a Hello"
    );

    // A dialer that does not trust the cluster authority fails.
    let other = Authority::load_or_create(&dir.path().join("other")).unwrap();
    let wrong = client_config(&other.cert_pem, None).unwrap();
    assert!(
        dial(&addr, hello("client", "h1"), Some(wrong))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_relay_passes_a_tls_session_through_unread() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::load_or_create(dir.path()).unwrap();
    let id = ca.issue("server", &local_names(&[])).unwrap();
    let config = server_config(&id, ClientAuth::None).unwrap();
    let node = Listener::tcp("127.0.0.1:0", config.clone()).await.unwrap();
    let to = node.address("127.0.0.1").unwrap();
    echo(node, "node");
    let relay = Listener::tcp("127.0.0.1:0", config).await.unwrap();
    let relay_addr = relay.address("127.0.0.1").unwrap();
    // A port nothing listens on.
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        Address::Tcp {
            host: "127.0.0.1".into(),
            port: l.local_addr().unwrap().port(),
        }
    };
    let (target, gone) = (to.clone(), closed.clone());
    relay.serve(hello("relay", "coord"), move |incoming| {
        let to = match incoming.hello() {
            Message::Hello { token, .. } if token.as_deref() == Some("gone") => gone.clone(),
            _ => target.clone(),
        };
        async move {
            let _ = incoming.pass_through(&to).await;
        }
    });
    let tls = client_config(&ca.cert_pem, None).unwrap();
    let (conn, node_hello) = dial_through(
        &relay_addr,
        hello("relay", "client"),
        &to,
        hello("client", "client"),
        tls.clone(),
    )
    .await
    .unwrap();
    let Message::Hello { role, .. } = &node_hello else {
        panic!()
    };
    assert_eq!(
        role, "server",
        "the Hello comes from the node, not the relay"
    );
    let (peer, _incoming) = Peer::start(conn, node_hello);
    let reply = peer
        .call_frame("echo", serde_json::Value::Null, Some(batch(100_000)))
        .await
        .unwrap();
    assert_eq!(reply.body.unwrap(), batch(100_000));

    // A node the relay cannot reach: the relay's error comes back.
    let mut relay_hello = hello("relay", "client");
    if let Message::Hello { token, .. } = &mut relay_hello {
        *token = Some("gone".into());
    }
    let Err(err) = dial_through(
        &relay_addr,
        relay_hello,
        &closed,
        hello("client", "client"),
        tls,
    )
    .await
    else {
        panic!("a relay that cannot reach its node answers with an error")
    };
    assert!(err.to_string().contains("connecting to"), "{err}");
}

#[tokio::test]
async fn mutual_tls_requires_a_cluster_certificate() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::load_or_create(dir.path()).unwrap();
    let server = ca.issue("node:a", &local_names(&[])).unwrap();
    let l = Listener::tcp(
        "127.0.0.1:0",
        server_config(&server, ClientAuth::Required(&ca.cert_pem)).unwrap(),
    )
    .await
    .unwrap();
    let addr = l.address("127.0.0.1").unwrap();
    echo(l, "a");
    let client = ca.issue("node:b", &local_names(&[])).unwrap();
    let ok = client_config(&ca.cert_pem, Some(&client)).unwrap();
    assert_eq!(round_trip(&addr, "b", Some(ok), 10).await, "tcp");
    let anonymous = client_config(&ca.cert_pem, None).unwrap();
    let r = async {
        let (conn, h) = dial(&addr, hello("client", "b"), Some(anonymous)).await?;
        let (peer, _i) = Peer::start(conn, h);
        peer.call("echo", serde_json::Value::Null).await
    }
    .await;
    assert!(r.is_err(), "no client certificate, no connection");
}

#[tokio::test]
async fn direct_pair_passes_frames_as_values() {
    let (a, b) = fg_protocol::transport::direct_pair(4);
    assert_eq!(a.kind, TransportKind::Direct);
    let (pa, _ia) = Peer::start(a, hello("a", "h"));
    let (pb, mut ib) = Peer::start(b, hello("b", "h"));
    tokio::spawn(async move {
        while let Some(f) = ib.recv().await {
            if let Message::Request { seq, .. } = f.message {
                pb.reply_frame(seq, Ok((serde_json::json!(1), f.body)))
                    .await
                    .unwrap();
            }
        }
    });
    let r = pa
        .call_frame("x", serde_json::Value::Null, Some(batch(5)))
        .await
        .unwrap();
    assert_eq!(r.body.unwrap(), batch(5));
}

#[tokio::test]
async fn a_dropped_connection_fails_waiting_requests() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("d.sock");
    Listener::unix(path.clone())
        .unwrap()
        .serve(hello("server", "h"), |incoming| async move {
            let (mut conn, _h) = incoming.accept().await.unwrap();
            // Read the request, then drop the connection without replying.
            let _ = conn.rx.recv().await;
            drop(conn);
        });
    let (conn, h) = dial(&Address::Unix(path), hello("client", "h"), None)
        .await
        .unwrap();
    let (peer, _i) = Peer::start(conn, h);
    assert!(peer.call("x", serde_json::Value::Null).await.is_err());
    peer.wait_closed().await;
}

#[tokio::test]
async fn buffers_already_in_shared_memory_are_lent_not_copied() {
    let shm = fg_protocol::transport::shm_dir();
    let name = format!("fg-test-lent-{}", std::process::id());
    let n = 200_000i64;
    let values: Vec<i64> = (0..n).collect();
    let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    if std::fs::write(shm.join(&name), &bytes).is_err() {
        return; // no shared-memory dir here
    }
    // The sender's memory holds what the file holds (as a mapping of it would).
    let buf = arrow_buffer::Buffer::from_vec(values);
    let _known =
        fg_protocol::transport::shareable::register(buf.as_ptr() as usize, buf.len(), &name, 0);
    let original = buf.as_ptr() as usize..buf.as_ptr() as usize + buf.len();
    let x = Int64Array::new(arrow_buffer::ScalarBuffer::new(buf, 0, n as usize), None);
    let b = RecordBatch::try_from_iter([("x", Arc::new(x) as ArrayRef)]).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("s.sock");
    echo(Listener::unix(path.clone()).unwrap(), "h1");
    let addr = Address::Unix(path);
    for (host, lent) in [("h1", true), ("h2", false)] {
        let (conn, server_hello) = dial(&addr, hello("client", host), None).await.unwrap();
        let (peer, _incoming) = Peer::start(conn, server_hello);
        let reply = peer
            .call_frame("echo", serde_json::Value::Null, Some(b.clone()))
            .await
            .unwrap()
            .body
            .unwrap();
        assert_eq!(reply, b);
        // Lent to the server and back, the reply's values are the sent buffer or a mapping
        // of its file; copied, they are in an arena.
        let at = reply.column(0).to_data().buffers()[0].as_ptr() as usize;
        let mapped = mapped_file(at);
        let shared = original.contains(&at) || mapped.ends_with(&name);
        assert_eq!(shared, lent, "values at {at:#x} in {mapped:?}");
    }
    let _ = std::fs::remove_file(shm.join(&name));
}

/// The file mapped at address `at` in this process ("" for anonymous memory).
fn mapped_file(at: usize) -> String {
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    for line in maps.lines() {
        let mut f = line.split_whitespace();
        let (lo, hi) = f.next().unwrap().split_once('-').unwrap();
        let (lo, hi) = (
            usize::from_str_radix(lo, 16).unwrap(),
            usize::from_str_radix(hi, 16).unwrap(),
        );
        if (lo..hi).contains(&at) {
            return f.nth(4).unwrap_or("").to_string();
        }
    }
    String::new()
}

/// A query's replies are acked one by one, and dropping them unread tells the sender to stop.
#[tokio::test]
async fn query_replies_are_acked_and_a_dropped_reader_stops_the_query() {
    let (a, b) = fg_protocol::transport::direct_pair(16);
    let (pa, _ia) = Peer::start(a, hello("a", "h"));
    let (pb, mut ib) = Peer::start(b, hello("b", "h"));
    let seq = pa.seq();
    let request = Message::Request {
        seq,
        method: "sql".into(),
        args: serde_json::json!({}),
    };
    let mut replies = pa.request_stream(Frame::new(request)).await.unwrap();
    assert!(matches!(
        ib.recv().await.unwrap().message,
        Message::Request { .. }
    ));
    for _ in 0..2 {
        pb.send_message(Message::SqlRows { seq, end: false })
            .await
            .unwrap();
    }
    replies.next().await.unwrap();
    replies.next().await.unwrap();
    for _ in 0..2 {
        assert!(matches!(ib.recv().await.unwrap().message, Message::Ack { seq: s } if s == seq));
    }
    drop(replies);
    assert!(matches!(
        ib.recv().await.unwrap().message,
        Message::SqlRows { seq: s, end: true } if s == seq
    ));
}
