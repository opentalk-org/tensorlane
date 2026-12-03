//! TCP+TLS carrier striped over `STRIPES` connections with round-robin chunk dispatch and cert/token auth.

use crate::{Accept, Faults, Link, Listener, Out, Writer, carrier_unix, lost};
use fg_model::{Error, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter, DuplexStream, ReadBuf};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::{TlsAcceptor, TlsConnector};

#[derive(Clone, Debug)]
pub struct Tls {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub remote: bool,
    pub token: Option<String>,
}

impl Tls {
    pub fn cluster_ca() -> Result<Vec<u8>> {
        let home = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_default());
        let ca = std::env::var("FG_CA").map_or_else(|_| home.join(".fieldgraph/ca.pem"), Into::into);
        std::fs::read(&ca).map_err(|e| Error::Invalid(format!("CA {}: {e}", ca.display())))
    }
}

#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Peer {
    pub token: Option<String>,
    pub cert: Option<String>,
    pub addr: String,
}

const TOKEN_MAX: usize = 1024;
const STRIPES: u8 = 22;
const CHUNK: usize = 1 << 20;
const CHUNK_HEAD: usize = 12;
const PENDING: usize = 32 << 20;
const BUF: u32 = 4 << 20;
const JOIN: Duration = Duration::from_secs(10);
const KEEPALIVE: [(u64, u64, u32, u64); 2] = [(2, 2, 4, 10), (10, 5, 4, 30)];

fn socket_for(ip: std::net::SocketAddr) -> Result<TcpSocket> {
    let sock = if ip.is_ipv4() { TcpSocket::new_v4() } else { TcpSocket::new_v6() }.map_err(lost)?;
    let _ = (sock.set_recv_buffer_size(BUF), sock.set_send_buffer_size(BUF));
    Ok(sock)
}

async fn resolve(addr: &str) -> Result<std::net::SocketAddr> {
    tokio::net::lookup_host(addr).await.map_err(lost)?.next().ok_or_else(|| lost("no addr"))
}

trait Conn: AsyncRead + AsyncWrite + Send + Unpin + 'static {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Conn for T {}

impl Link {
    pub async fn dial_tcp(addr: &str, tls: Tls) -> Result<Link> {
        let connector = TlsConnector::from(Arc::new(client_config(&tls)?));
        let host = addr.rsplit_once(':').map_or(addr, |(h, _)| h.trim_matches(['[', ']']));
        let name =
            ServerName::try_from(host.to_owned()).map_err(|e| Error::Invalid(format!("{addr}: {e}")))?;
        let token = tls.token.clone().unwrap_or_default().into_bytes();
        if token.len() > TOKEN_MAX {
            return Err(Error::Invalid(format!("a token is at most {TOKEN_MAX} bytes")));
        }
        let mut hello: Vec<u8> = (token.len() as u16).to_le_bytes().into_iter().chain(token).collect();
        hello.extend(RandomState::new().hash_one(Instant::now()).to_le_bytes());
        let (mut dials, remote, ip) = (JoinSet::new(), tls.remote, resolve(addr).await?);
        for i in 0..STRIPES {
            let (connector, name) = (connector.clone(), name.clone());
            let hello: Vec<u8> = hello.iter().copied().chain([i, STRIPES]).collect();
            dials.spawn(async move {
                let tcp = socket_for(ip)?.connect(ip).await.map_err(lost)?;
                options(&tcp, remote).map_err(lost)?;
                let mut s = connector
                    .connect(name, BufWriter::with_capacity(CHUNK + (16 << 10), tcp))
                    .await
                    .map_err(lost)?;
                s.write_all(&hello).await.map_err(lost)?;
                s.flush().await.map_err(lost)?;
                Ok::<_, Error>((i, Box::new(s) as Box<dyn Conn>))
            });
        }
        let mut conns: Vec<_> = dials.join_all().await.into_iter().collect::<Result<_>>()?;
        conns.sort_by_key(|c| c.0);
        let peer = Peer { token: None, cert: None, addr: addr.to_owned() };
        Ok(start(conns.into_iter().map(|c| c.1).collect(), 1, peer))
    }

    pub fn peer(&self) -> Peer {
        self.peer.clone()
    }
    pub async fn dial_trusted(addr: &str) -> Result<Link> {
        let (ca, token) = (Tls::cluster_ca()?, std::env::var("FG_TOKEN").ok());
        Link::dial_tcp(addr, Tls { ca, cert: vec![], key: vec![], remote: true, token }).await
    }
    pub async fn dial_cluster(addr: &str, first: &str) -> Result<(Link, crate::Stream)> {
        let link = Link::dial_trusted(addr).await?;
        let stream = link.open(first).await?;
        stream.send(fg_model::wire::Msg::Mark(fg_model::wire::Mark::End)).await?;
        Ok((link, stream))
    }
}

pub(crate) struct Gather {
    pub(crate) links: tokio::sync::Mutex<mpsc::Receiver<Link>>,
    pub(crate) addr: String,
    task: tokio::task::AbortHandle,
}

impl Drop for Gather {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Listener {
    pub async fn bind_tcp(addr: &str, tls: Tls) -> Result<Listener> {
        let (acceptor, ip) = (TlsAcceptor::from(Arc::new(server_config(&tls)?)), resolve(addr).await?);
        let sock = socket_for(ip)?;
        let _ = sock.set_reuseaddr(true);
        sock.bind(ip).map_err(lost)?;
        let socket = sock.listen(1024).map_err(lost)?;
        let addr = socket.local_addr().map_err(lost)?.to_string();
        let (tx, rx) = mpsc::channel(crate::ACCEPTS);
        let task = tokio::spawn(gather(socket, acceptor, tls.remote, tx)).abort_handle();
        Ok(Listener(Accept::Tcp(Gather { links: tokio::sync::Mutex::new(rx), addr, task })))
    }
}

type Groups = Arc<Mutex<HashMap<u64, (Instant, Vec<Option<Box<dyn Conn>>>, Peer)>>>;

async fn gather(socket: TcpListener, acceptor: TlsAcceptor, remote: bool, tx: mpsc::Sender<Link>) {
    let groups = Groups::default();
    while let Ok((tcp, from)) = socket.accept().await {
        groups.lock().unwrap().retain(|_, g| g.0.elapsed() < JOIN);
        let (acceptor, groups, tx) = (acceptor.clone(), groups.clone(), tx.clone());
        tokio::spawn(async move {
            let hello = tokio::time::timeout(JOIN, async {
                options(&tcp, remote)?;
                let mut s = acceptor.accept(BufWriter::with_capacity(CHUNK + (16 << 10), tcp)).await?;
                let cert = s.get_ref().1.peer_certificates().and_then(|c| common_name(c.first()?));
                let mut len = [0; 2];
                s.read_exact(&mut len).await?;
                let mut token = vec![0; (u16::from_le_bytes(len) as usize).min(TOKEN_MAX)];
                s.read_exact(&mut token).await?;
                let mut stripe = [0; 10];
                s.read_exact(&mut stripe).await?;
                let token = cert.clone().or_else(|| String::from_utf8(token).ok().filter(|t| !t.is_empty()));
                Ok::<_, std::io::Error>((s, Peer { token, cert, addr: from.to_string() }, stripe))
            });
            let Ok(Ok((s, peer, stripe))) = hello.await else { return };
            let (nonce, i, n) =
                (u64::from_le_bytes(stripe[..8].try_into().unwrap()), stripe[8] as usize, stripe[9] as usize);
            let (_, conns, peer) = {
                let mut g = groups.lock().unwrap();
                let same = (peer.token.clone(), peer.cert.clone());
                let e = g.entry(nonce).or_insert_with(|| (Instant::now(), vec![], peer));
                e.1.resize_with(n, || None);
                if (&e.2.token, &e.2.cert) != (&same.0, &same.1)
                    || i >= n
                    || e.1[i].replace(Box::new(s)).is_some()
                {
                    return drop(g.remove(&nonce));
                }
                if !e.1.iter().all(Option::is_some) {
                    return;
                }
                g.remove(&nonce).unwrap()
            };
            let _ = tx.send(start(conns.into_iter().flatten().collect(), 0, peer)).await;
        });
    }
}

fn start(conns: Vec<Box<dyn Conn>>, side: u64, peer: Peer) -> Link {
    let (sink, frames) = tokio::io::duplex(PENDING);
    let out = Out::Socket(Writer::new(Box::new(BufWriter::with_capacity(CHUNK, sink)), None));
    let (mut link, inlet) = Link::new(out, side, Faults::default());
    link.peer = peer;
    let (room, (tx, rx)) = (Arc::new(tokio::sync::Notify::new()), mpsc::channel(128));
    let mut stripes = Vec::with_capacity(conns.len());
    for conn in conns {
        let ((read, write), (stx, srx)) = (tokio::io::split(conn), mpsc::channel::<Vec<u8>>(2));
        stripes.push(stx);
        let room = room.clone();
        tokio::spawn(async move {
            let (mut w, mut rx) = (write, srx);
            while let Some(chunk) = rx.recv().await {
                room.notify_one();
                if w.write_all(&chunk).await.is_err() || (rx.is_empty() && w.flush().await.is_err()) {
                    break;
                }
            }
            room.notify_one();
        });
        tokio::spawn(receive(read, tx.clone()));
    }
    drop(tx);
    tokio::spawn(dispatch(frames, stripes, room));
    tokio::spawn(async move {
        let Err(e) = carrier_unix::read(Joined::new(rx), &inlet, None, None).await;
        inlet.lost(&e.to_string());
    });
    link
}

async fn dispatch(
    mut frames: DuplexStream,
    stripes: Vec<mpsc::Sender<Vec<u8>>>,
    room: Arc<tokio::sync::Notify>,
) {
    let (mut seq, mut rr) = (0u64, 0usize);
    loop {
        let mut msg = vec![0; CHUNK_HEAD + CHUNK];
        let Some(n) = frames.read(&mut msg[CHUNK_HEAD..]).await.ok().filter(|&n| n > 0) else { return };
        msg.truncate(CHUNK_HEAD + n);
        msg[..8].copy_from_slice(&seq.to_le_bytes());
        msg[8..CHUNK_HEAD].copy_from_slice(&(n as u32).to_le_bytes());
        seq += 1;
        while !msg.is_empty() {
            let (notified, mut open) = (room.notified(), false);
            for k in 0..stripes.len() {
                let i = (rr + k) % stripes.len();
                match stripes[i].try_send(msg) {
                    Ok(()) => {
                        (rr, msg) = ((i + 1) % stripes.len(), Vec::new());
                        break;
                    }
                    Err(mpsc::error::TrySendError::Full(c)) => (open, msg) = (true, c),
                    Err(mpsc::error::TrySendError::Closed(c)) => msg = c,
                }
            }
            if !msg.is_empty() {
                if !open {
                    return;
                }
                notified.await;
            }
        }
    }
}

type Chunk = std::io::Result<(u64, Vec<u8>)>;

async fn receive(mut r: impl AsyncRead + Unpin, tx: mpsc::Sender<Chunk>) {
    loop {
        let chunk = async {
            let mut head = [0; CHUNK_HEAD];
            r.read_exact(&mut head).await?;
            let len = u32::from_le_bytes(head[8..].try_into().unwrap()) as usize;
            if len > CHUNK {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "a chunk over CHUNK bytes"));
            }
            let mut chunk = vec![0; len];
            r.read_exact(&mut chunk).await?;
            Ok((u64::from_le_bytes(head[..8].try_into().unwrap()), chunk))
        }
        .await;
        let failed = chunk.is_err();
        if tx.send(chunk).await.is_err() || failed {
            return;
        }
    }
}

struct Joined {
    rx: mpsc::Receiver<Chunk>,
    held: BTreeMap<u64, Vec<u8>>,
    next: u64,
    chunk: Vec<u8>,
    at: usize,
}

impl Joined {
    fn new(rx: mpsc::Receiver<Chunk>) -> Self {
        Self { rx, held: BTreeMap::new(), next: 0, chunk: vec![], at: 0 }
    }
}

impl AsyncRead for Joined {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let me = &mut *self;
        loop {
            if me.at < me.chunk.len() {
                let n = buf.remaining().min(me.chunk.len() - me.at);
                buf.put_slice(&me.chunk[me.at..me.at + n]);
                me.at += n;
                return Poll::Ready(Ok(()));
            }
            if let Some(chunk) = me.held.remove(&me.next) {
                (me.next, me.chunk, me.at) = (me.next + 1, chunk, 0);
                continue;
            }
            match std::task::ready!(me.rx.poll_recv(cx)) {
                Some(Ok((seq, chunk))) => drop(me.held.insert(seq, chunk)),
                Some(Err(e)) => return Poll::Ready(Err(e)),
                None => return Poll::Ready(Ok(())),
            }
        }
    }
}

pub(crate) fn options(tcp: &TcpStream, remote: bool) -> std::io::Result<()> {
    let ((idle, interval, probes, timeout), s) = (KEEPALIVE[remote as usize], Duration::from_secs);
    let keepalive =
        socket2::TcpKeepalive::new().with_time(s(idle)).with_interval(s(interval)).with_retries(probes);
    let sock = socket2::SockRef::from(tcp);
    sock.set_tcp_nodelay(true)?;
    sock.set_tcp_notsent_lowat(CHUNK as u32)?;
    sock.set_tcp_keepalive(&keepalive)?;
    sock.set_tcp_user_timeout(Some(s(timeout)))
}

fn bad_tls(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("tls: {e}"))
}
fn roots(ca: &[u8]) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca) {
        roots.add(cert.map_err(bad_tls)?).map_err(bad_tls)?;
    }
    Ok(roots)
}
fn identity(tls: &Tls) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>> {
    if tls.cert.is_empty() {
        return Ok(None);
    }
    let chain = CertificateDer::pem_slice_iter(&tls.cert).collect::<Result<_, _>>().map_err(bad_tls)?;
    Ok(Some((chain, PrivateKeyDer::from_pem_slice(&tls.key).map_err(bad_tls)?)))
}
fn client_config(tls: &Tls) -> Result<ClientConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let b = ClientConfig::builder().with_root_certificates(roots(&tls.ca)?);
    match identity(tls)? {
        Some((chain, key)) => b.with_client_auth_cert(chain, key).map_err(bad_tls),
        None => Ok(b.with_no_client_auth()),
    }
}
fn server_config(tls: &Tls) -> Result<ServerConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (chain, key) = identity(tls)?.ok_or_else(|| bad_tls("a listener needs a certificate"))?;
    let v = WebPkiClientVerifier::builder(Arc::new(roots(&tls.ca)?))
        .allow_unauthenticated()
        .build()
        .map_err(bad_tls)?;
    ServerConfig::builder().with_client_cert_verifier(v).with_single_cert(chain, key).map_err(bad_tls)
}
fn common_name(cert: &CertificateDer) -> Option<String> {
    const CN: [u8; 5] = [0x06, 0x03, 0x55, 0x04, 0x03];
    let at = cert.windows(CN.len()).rposition(|w| w == CN)? + CN.len();
    let (len, value) = (*cert.get(at + 1)? as usize, at + 2);
    String::from_utf8(cert.get(value..value + len).filter(|_| len < 0x80)?.to_vec()).ok()
}

#[cfg(test)]
#[path = "tests/carrier_tcp.rs"]
mod tests;
