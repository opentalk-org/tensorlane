//! Peers that break the protocol, streams that end early and connections that fail.
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tl_types::PeerId;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use super::connection::{dial_quic, dial_tcp};
use super::frame::{read_credit, send_credit};
use super::*;
use crate::credit::{Credit, until};
use crate::payload::{Form, PayloadRef, SpoolFrame};

const WINDOW: Credit = Credit { frames: 8, bytes: 8 << 20 };

async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(20), future).await.expect("took too long")
}

struct Authority {
    issuer: Issuer<'static, KeyPair>,
    certificate: Vec<u8>,
}

impl Authority {
    fn new() -> Self {
        let mut params = CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap().der().to_vec();
        Self { issuer: Issuer::new(params, key), certificate }
    }

    fn identity(&self, peer: &str) -> PeerIdentity {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec![peer.to_owned()]).unwrap();
        let certificate = params.signed_by(&key, &self.issuer).unwrap().der().to_vec();
        let (cluster_ca, key) = (self.certificate.clone(), key.serialize_der());
        PeerIdentity { peer_id: peer.into(), cluster_ca, certificates: vec![certificate], key }
    }

    fn tls(&self, peer: &str) -> Arc<Tls> {
        Arc::new(Tls::new(self.identity(peer)).unwrap())
    }
}

/// Collects accepted streams.
#[derive(Default)]
struct Accept {
    streams: Mutex<Vec<(SendStream, Reader)>>,
    arrived: Notify,
}

impl Streams for Accept {
    async fn stream(&self, _: Route, out: SendStream, input: Reader) {
        self.streams.lock().unwrap().push((out, input));
        self.arrived.notify_waiters();
    }

    fn waiting(&self, _: PeerId, _: Connection) {}
}

impl Accept {
    async fn next(&self) -> (SendStream, Reader) {
        soon(until(&self.arrived, || self.streams.lock().unwrap().pop())).await
    }
}

/// Peer `b`, and a connection of `a` to it.
struct Pair {
    accept: Arc<Accept>,
    connection: Connection,
    _listener: JoinSet<()>,
}

impl Pair {
    async fn new() -> Self {
        let authority = Authority::new();
        let accept = Arc::new(Accept::default());
        let (addr, listener) = start(authority.tls("b"), accept.clone(), false).await;
        let connection = dial_tcp(&authority.tls("a"), "b", &addr.to_string()).await.unwrap();
        Self { accept, connection, _listener: listener }
    }

    /// Both ends of a new stream.
    async fn stream(&self) -> [(SendStream, Reader); 2] {
        let near = open(&self.connection, "b").await;
        [near, self.accept.next().await]
    }
}

async fn start(tls: Arc<Tls>, streams: Arc<impl Streams>, closed_quic: bool) -> (SocketAddr, JoinSet<()>) {
    let listener = PeerListener::bind((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
    let (addr, quic) = (listener.local_addr(), quic_endpoint(&tls, listener.udp).unwrap());
    if closed_quic {
        quic.close(0_u32.into(), b"");
    }
    let mut task = JoinSet::new();
    task.spawn(listen(tls, listener.tcp, Some(quic), streams));
    (addr, task)
}

async fn open(connection: &Connection, to: &str) -> (SendStream, Reader) {
    let (mut out, input) = connection.open().await.unwrap();
    let route = Route { from: "a".into(), to: to.into(), run_id: "run".into() };
    send_control(&mut out, &route).await.unwrap();
    (out, Reader::new(input))
}

fn bytes(fill: u8, len: usize) -> PayloadRef {
    PayloadRef::Bytes(Bytes::from(vec![fill; len]))
}

/// A fragment as it looks on the wire, whether or not it makes sense.
fn fragment(form: Form, last: bool, seq: u64, total: u64, body: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u8(form as u8);
    out.put_u8(last.into());
    out.put_u16_le(0);
    out.put_u32_le(body.len() as u32);
    out.put_u64_le(seq);
    out.put_u64_le(total);
    out.extend_from_slice(body);
    out.freeze()
}

/// What a receiver says to the last of these fragments. The ones before do not complete a payload.
async fn receive(fragments: &[Bytes]) -> Wire<Option<SpoolFrame>> {
    let pair = Pair::new().await;
    let [(mut out, _back), (far_out, far_input)] = pair.stream().await;
    let mut receiver = Receiver::new(far_input, far_out, WINDOW, 0).unwrap();
    for fragment in fragments {
        out.send(fragment.clone()).await.unwrap();
    }
    soon(receiver.recv()).await
}

fn is_violation(received: &Wire<Option<SpoolFrame>>) -> bool {
    matches!(received, Err(Broken::Failed(error)) if error.to_string().contains("broke the order"))
}

#[tokio::test]
async fn crafted_fragments_are_refused() {
    let huge = 2 << 30;
    let first = fragment(Form::Bytes, false, 0, 3, b"x");
    assert!(is_violation(&receive(&[fragment(Form::Bytes, false, 0, huge, b"x")]).await), "over the window");
    assert!(is_violation(&receive(&[fragment(Form::Bytes, false, 0, 3, b"")]).await), "no progress");
    assert!(is_violation(&receive(&[first.clone(), fragment(Form::Bytes, false, 0, 3, b"")]).await));
    assert!(is_violation(&receive(&[fragment(Form::Bytes, false, 0, 1, b"xy")]).await), "too long");
    assert!(is_violation(&receive(&[fragment(Form::Bytes, false, 1, 1, b"x")]).await), "a gap");
    // Every fragment repeats what the first one said.
    for other in [
        fragment(Form::Bytes, false, 0, 2, b"y"),
        fragment(Form::Bytes, true, 0, 3, b"yz"),
        fragment(Form::Batch, false, 0, 3, b"yz"),
        fragment(Form::Bytes, false, 1, 3, b"yz"),
    ] {
        assert!(is_violation(&receive(&[first.clone(), other]).await));
    }
    let whole = receive(&[first, fragment(Form::Bytes, false, 0, 3, b"yz")]).await.unwrap().unwrap();
    assert_eq!(whole.payload, PayloadRef::Bytes(Bytes::from_static(b"xyz")));
    let empty = receive(&[fragment(Form::Bytes, true, 0, 0, b"")]).await.unwrap().unwrap();
    assert!(empty.last && empty.payload == bytes(0, 0));
}

#[tokio::test]
async fn a_payload_returns_its_credit_only_as_a_whole() {
    let pair = Pair::new().await;
    let [(mut out, mut back), (far_out, far_input)] = pair.stream().await;
    let mut receiver = Receiver::new(far_input, far_out, WINDOW, 0).unwrap();
    out.send(fragment(Form::Bytes, false, 0, WINDOW.bytes, &[1; 1 << 20])).await.unwrap();
    let waiting = tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await;
    assert!(waiting.is_err(), "the rest is missing");
    // The window is taken, although only an eighth of it arrived.
    out.send(fragment(Form::Bytes, false, 0, WINDOW.bytes, &[1; 1 << 20])).await.unwrap();
    let early = tokio::time::timeout(Duration::from_millis(100), async {
        tokio::join!(receiver.recv(), read_credit(&mut back)).1
    });
    assert!(early.await.is_err(), "credit for bytes that are still in memory");
    for _ in 2..8 {
        out.send(fragment(Form::Bytes, false, 0, WINDOW.bytes, &[1; 1 << 20])).await.unwrap();
    }
    assert_eq!(soon(receiver.recv()).await.unwrap().unwrap().payload, bytes(1, 8 << 20));
    let (_, credit) = soon(async { tokio::join!(biased_recv(&mut receiver), read_credit(&mut back)) }).await;
    assert_eq!(credit.unwrap(), (1, Credit { frames: 1, bytes: WINDOW.bytes }));
}

/// Ask for a payload that does not come.
async fn biased_recv(receiver: &mut Receiver) {
    let _ = tokio::time::timeout(Duration::from_millis(100), receiver.recv()).await;
}

#[tokio::test]
async fn forged_confirmations_are_refused() {
    // Payload 5 was sent, so 5 and 6 are the only answers.
    for (next, fine) in [(4, false), (5, true), (6, true), (7, false), (u64::MAX, false)] {
        let pair = Pair::new().await;
        let [(out, back), (mut far_out, _far_input)] = pair.stream().await;
        let mut sender = Sender::new(out, back, WINDOW, 5).unwrap();
        sender.send(&SpoolFrame { seq: 5, payload: bytes(1, 10), last: false }).await.unwrap();
        send_credit(&mut far_out, next, Credit { frames: 1, bytes: 10 }).await.unwrap();
        let returned = soon(sender.returned()).await;
        assert_eq!(returned.is_ok(), fine, "{next}: {returned:?}");
        assert_eq!(sender.confirmed(), if fine { next } else { 5 });
    }
}

#[tokio::test]
async fn a_payload_larger_than_the_window_travels_alone() {
    let pair = Pair::new().await;
    let window = Credit { frames: 4, bytes: 1 << 20 };
    let [(out, back), (far_out, far_input)] = pair.stream().await;
    let mut sender = Sender::new(out, back, window, 0).unwrap();
    let mut receiver = Receiver::new(far_input, far_out, window, 0).unwrap();
    let sizes = [10, 5 << 20, 1 << 20, 0, 3 << 20];
    let sent = tokio::spawn(async move {
        for (seq, size) in (0_u64..).zip(sizes) {
            let frame = SpoolFrame { seq, payload: bytes(seq as u8, size), last: seq == 4 };
            sender.send(&frame).await.unwrap();
        }
        sender.finish(5).await.unwrap();
    });
    for (seq, size) in (0_u64..).zip(sizes) {
        assert_eq!(soon(receiver.recv()).await.unwrap().unwrap().payload, bytes(seq as u8, size));
    }
    assert!(soon(receiver.recv()).await.unwrap().is_none());
    soon(sent).await.unwrap();

    let [(out, back), _far] = pair.stream().await;
    let mut sender = Sender::new(out, back, window, 0).unwrap();
    let frame = SpoolFrame { seq: 0, payload: bytes(0, largest(window) as usize + 1), last: true };
    let refused = sender.send(&frame).await;
    assert!(matches!(&refused, Err(Broken::Failed(error)) if error.to_string().contains("must be stored")));
}

#[tokio::test]
async fn a_cancelled_stream_leaves_the_others_alone() {
    let pair = Pair::new().await;
    let [(mut out, mut input), (mut far_out, mut far_input)] = pair.stream().await;
    // Some of these are gone before the other side accepts them.
    for _ in 0..200 {
        drop(pair.connection.open().await.unwrap());
        out.send(Bytes::from_static(b"ping")).await.unwrap();
        assert_eq!(soon(far_input.exact(4)).await.unwrap().unwrap(), "ping");
        far_out.send(Bytes::from_static(b"pong")).await.unwrap();
        assert_eq!(soon(input.exact(4)).await.unwrap().unwrap(), "pong");
    }
    let [(mut out, _input), (_far_out, mut far_input)] = pair.stream().await;
    out.send(Bytes::from_static(b"new")).await.unwrap();
    assert_eq!(soon(far_input.exact(3)).await.unwrap().unwrap(), "new");
}

/// Takes its time for every stream.
struct Slow {
    changed: Notify,
    /// Streams that started and that finished.
    counts: Mutex<(u32, u32)>,
    release: tokio::sync::Semaphore,
}

impl Streams for Slow {
    async fn stream(&self, _: Route, _out: SendStream, _input: Reader) {
        self.counts.lock().unwrap().0 += 1;
        self.changed.notify_waiters();
        self.release.acquire().await.unwrap().forget();
        self.counts.lock().unwrap().1 += 1;
        self.changed.notify_waiters();
    }

    fn waiting(&self, _: PeerId, _: Connection) {}
}

#[tokio::test]
async fn requests_outlive_their_connection() {
    let authority = Authority::new();
    let release = tokio::sync::Semaphore::new(0);
    let slow = Arc::new(Slow { changed: Notify::new(), counts: Mutex::default(), release });
    let socket = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let addr = socket.local_addr().unwrap().to_string();
    let (tls, streams) = (authority.tls("b"), slow.clone());
    let served = tokio::spawn(async move {
        let accepted = connection::accept_tcp(&tls, socket.accept().await.unwrap().0).await;
        let Ok((connection::Accepted::Forward(incoming), certificate)) = accepted else { panic!("refused") };
        serve(incoming, certificate, streams).await
    });
    let connection = dial_tcp(&authority.tls("a"), "b", &addr).await.unwrap();
    let stream = open(&connection, "b").await;
    soon(until(&slow.changed, || (slow.counts.lock().unwrap().0 == 1).then_some(()))).await;
    drop((stream, connection));
    let running = soon(served).await.unwrap();
    assert_eq!(*slow.counts.lock().unwrap(), (1, 0), "the connection is over, the request is not");
    slow.release.add_permits(1);
    soon(drain(running)).await;
    assert_eq!(*slow.counts.lock().unwrap(), (1, 1));
}

#[tokio::test]
async fn tcp_goes_on_without_quic() {
    let authority = Authority::new();
    let accept = Arc::new(Accept::default());
    let (addr, _listener) = start(authority.tls("b"), accept.clone(), true).await;
    for _ in 0..3 {
        let connection = dial_tcp(&authority.tls("a"), "b", &addr.to_string()).await.unwrap();
        let _near = open(&connection, "b").await;
        accept.next().await;
    }
}

#[tokio::test]
async fn dialers_must_name_the_protocol_and_reach_the_address_family() {
    let authority = Authority::new();
    let (addr, _listener) = start(authority.tls("b"), Arc::new(Accept::default()), false).await;
    let mut tls = Tls::new(authority.identity("a")).unwrap();
    let mut client = (*tls.forward).clone();
    client.alpn_protocols.clear();
    tls.forward = Arc::new(client);
    let refused = async {
        let connection = dial_tcp(&tls, "b", &addr.to_string()).await?;
        let (mut out, input) = connection.open().await?;
        send_control(&mut out, &Route { from: "a".into(), to: "b".into(), run_id: String::new() }).await?;
        Reader::new(input).any().await
    };
    assert!(matches!(soon(refused).await, Err(Broken::Lost(_))));

    let socket = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let endpoint = quic_endpoint(&authority.tls("a"), socket).unwrap();
    let unreachable = soon(dial_quic(&endpoint, "b", "[::1]:9")).await.err();
    assert!(matches!(unreachable, Some(Broken::Lost(cause)) if cause.contains("can reach")));
}

#[tokio::test]
async fn a_relay_tells_lost_peers_from_those_that_stop() {
    let authority = Authority::new();
    let listener = PeerListener::bind((Ipv4Addr::LOCALHOST, 0).into()).await.unwrap();
    let addr = listener.local_addr().to_string();
    let _relay = Relay::start(listener, authority.identity("relay")).unwrap();
    let connection = dial_tcp(&authority.tls("a"), "relay", &addr).await.unwrap();
    let (_out, mut input) = open(&connection, "b").await;
    let absent = soon(read_control::<()>(&mut input)).await;
    assert!(matches!(absent, Err(Broken::Lost(_))), "not connected yet: {absent:?}");

    let accept = Arc::new(Accept::default());
    let incoming = dial_reverse(&authority.tls("b"), "relay", &addr).await.unwrap();
    let mut waiting = JoinSet::new();
    waiting.spawn(serve(incoming, None, accept.clone()));
    // The relay registers the peer a moment after the handshake.
    let mut near = soon(async {
        loop {
            let (out, mut input) = open(&connection, "b").await;
            tokio::select! {
                _ = input.any() => {}
                far = accept.next() => return ((out, input), far),
            }
        }
    })
    .await;
    // `b` wants no more of the first stream.
    drop(near.1);
    let stopped = soon(near.0.1.any()).await;
    assert_eq!(stopped, Err(Broken::Cancelled));
    // Then it loses its connection.
    let mut near = open(&connection, "b").await;
    let _far = accept.next().await;
    waiting.shutdown().await;
    let lost = soon(near.1.any()).await;
    assert!(matches!(lost, Err(Broken::Lost(_))), "{lost:?}");
}

#[tokio::test]
async fn a_new_certificate_replaces_one_that_expired() {
    let authority = Authority::new();
    let expired = |peer: &str| {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![peer.into()]).unwrap();
        params.not_after = rcgen::date_time_ymd(2020, 1, 1);
        let certificate = params.signed_by(&key, &authority.issuer).unwrap().der().to_vec();
        PeerIdentity { certificates: vec![certificate], key: key.serialize_der(), ..authority.identity(peer) }
    };
    let (a, b) = (Tls::new(expired("a")).unwrap(), Arc::new(Tls::new(expired("b")).unwrap()));
    let accept = Arc::new(Accept::default());
    let (addr, _listener) = start(b.clone(), accept.clone(), false).await;
    assert!(dial_tcp(&a, "b", &addr.to_string()).await.is_err(), "the certificate of the server has expired");
    b.renew(&authority.identity("b")).unwrap();
    let refused = async {
        let connection = dial_tcp(&a, "b", &addr.to_string()).await?;
        let (_out, input) = connection.open().await?;
        Reader::new(input).any().await
    };
    assert!(soon(refused).await.is_err(), "that of the client has as well");
    a.renew(&authority.identity("a")).unwrap();
    let connection = dial_tcp(&a, "b", &addr.to_string()).await.unwrap();
    let _near = open(&connection, "b").await;
    accept.next().await;
    assert!(a.renew(&authority.identity("b")).is_err(), "it is of another peer");
    assert!(a.renew(&Authority::new().identity("a")).is_err(), "it is of another cluster");
}
