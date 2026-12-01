//! The TCP+TLS carrier: one link striped over `STRIPES` connections (architecture §4).
//!
//! The dialer opens every stripe at once, runs TLS on each, then sends a hello on each: a u16 LE
//! length and that many bytes of its token (none: length 0), the link's random nonce (u64 LE), the
//! stripe's index and the stripe count. The listener groups stripes by nonce and starts the link
//! once all have arrived with the same peer; an incomplete group is dropped after `JOIN`.
//!
//! The link's frames (the unix carrier's, bodies inline) are one byte stream cut into chunks of at
//! most `CHUNK` bytes, each sent as its seq (u64 LE), its length (u32 LE) and its bytes. A stripe
//! takes the next chunk once its socket has sent all but `CHUNK` (`TCP_NOTSENT_LOWAT`), so a stripe
//! whose window is cold holds one chunk, not a stream's data; the reader joins chunks in seq order.
//! Why stripes: at 150 ms one connection moves its send buffer per round trip (`tcp_wmem` max,
//! 4 MiB by default: ~26 MB/s) and halves its window at each loss; stripes add their windows.
//! Credit (64 MiB per stream, 256 MiB per link) bounds the chunks held out of order.
//!
//! The listener asks for a client certificate signed by `ca` but accepts none; the peer's token
//! is the common name of the certificate it presented, else the token the hello carries.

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
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// TLS material of a TCP carrier (PEM).
#[derive(Clone, Debug)]
pub struct Tls {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub remote: bool,
    /// The dialer's token (`FG_TOKEN`), sent in the hello.
    pub token: Option<String>,
}

impl Tls {
    /// The cluster's CA certificate (PEM): `FG_CA`, else `~/.fieldgraph/ca.pem`.
    pub fn cluster_ca() -> Result<Vec<u8>> {
        let home = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_default());
        let ca = std::env::var("FG_CA").map_or_else(|_| home.join(".fieldgraph/ca.pem"), Into::into);
        std::fs::read(&ca).map_err(|e| Error::Invalid(format!("CA {}: {e}", ca.display())))
    }
}

/// Who is on the other end of a link.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Peer {
    /// The common name of its client certificate, else the token its hello carried.
    pub token: Option<String>,
    /// The common name of a client certificate the CA verified: never a hello's token.
    pub cert: Option<String>,
    pub addr: String,
}

const TOKEN_MAX: usize = 1024;
/// Connections per link.
const STRIPES: u8 = 16;
/// The most bytes of a chunk, and of a socket's unsent bytes before its stripe takes a chunk.
const CHUNK: usize = 256 << 10;
/// A chunk's seq and length.
const CHUNK_HEAD: usize = 12;
/// Bytes of frames a link holds before its stripes take them.
const PENDING: usize = 1 << 20;
/// How long a stripe may take to arrive and say hello.
const JOIN: Duration = Duration::from_secs(10);
/// Keepalive idle, interval, probes and user timeout: loopback, remote (architecture §4).
const KEEPALIVE: [(u64, u64, u32, u64); 2] = [(2, 2, 4, 10), (10, 5, 4, 30)];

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
        let (mut dials, remote) = (JoinSet::new(), tls.remote);
        for i in 0..STRIPES {
            let (connector, name, addr) = (connector.clone(), name.clone(), addr.to_owned());
            let hello: Vec<u8> = hello.iter().copied().chain([i, STRIPES]).collect();
            dials.spawn(async move {
                let tcp = TcpStream::connect(&addr).await.map_err(lost)?;
                options(&tcp, remote).map_err(lost)?;
                let mut s = connector.connect(name, tcp).await.map_err(lost)?;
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

    /// A link to a cluster process at `addr`, trusting `FG_CA`, else `~/.fieldgraph/ca.pem`; the
    /// hello carries `FG_TOKEN`.
    pub async fn dial_trusted(addr: &str) -> Result<Link> {
        let (ca, token) = (Tls::cluster_ca()?, std::env::var("FG_TOKEN").ok());
        Link::dial_tcp(addr, Tls { ca, cert: vec![], key: vec![], remote: true, token }).await
    }

    /// A link to `fg server` at `addr` and its first stream `first`, which the server routes the
    /// link by.
    pub async fn dial_cluster(addr: &str, first: &str) -> Result<(Link, crate::Stream)> {
        let link = Link::dial_trusted(addr).await?;
        let stream = link.open(first).await?;
        stream.send(fg_model::wire::Msg::Mark(fg_model::wire::Mark::End)).await?;
        Ok((link, stream))
    }
}

/// The accept side of TCP links: a task that gathers stripes into links.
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
        let acceptor = TlsAcceptor::from(Arc::new(server_config(&tls)?));
        let socket = TcpListener::bind(addr).await.map_err(lost)?;
        let addr = socket.local_addr().map_err(lost)?.to_string();
        let (tx, rx) = mpsc::channel(crate::ACCEPTS);
        let task = tokio::spawn(gather(socket, acceptor, tls.remote, tx)).abort_handle();
        let links = tokio::sync::Mutex::new(rx);
        Ok(Listener(Accept::Tcp(Gather { links, addr, task })))
    }
}

/// Stripes of each link by nonce: when the first arrived, the stripes by index, and the peer.
type Groups = Arc<Mutex<HashMap<u64, (Instant, Vec<Option<Box<dyn Conn>>>, Peer)>>>;

/// Accepts stripes until the socket fails, and sends each complete link.
async fn gather(socket: TcpListener, acceptor: TlsAcceptor, remote: bool, tx: mpsc::Sender<Link>) {
    let groups = Groups::default();
    while let Ok((tcp, from)) = socket.accept().await {
        groups.lock().unwrap().retain(|_, g| g.0.elapsed() < JOIN);
        let (acceptor, groups, tx) = (acceptor.clone(), groups.clone(), tx.clone());
        tokio::spawn(async move {
            let hello = tokio::time::timeout(JOIN, async {
                options(&tcp, remote)?;
                let mut s = acceptor.accept(tcp).await?;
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
            let nonce = u64::from_le_bytes(stripe[..8].try_into().unwrap());
            let (i, n) = (stripe[8] as usize, stripe[9] as usize);
            let (_, conns, peer) = {
                let mut groups = groups.lock().unwrap();
                let (same, at) = ((peer.token.clone(), peer.cert.clone()), Instant::now());
                let group = groups.entry(nonce).or_insert_with(|| (at, vec![], peer));
                group.1.resize_with(n, || None);
                let other = (&group.2.token, &group.2.cert) != (&same.0, &same.1);
                if other || i >= n || group.1[i].replace(Box::new(s)).is_some() {
                    return drop(groups.remove(&nonce));
                }
                match group.1.iter().all(Option::is_some) {
                    true => groups.remove(&nonce).unwrap(),
                    false => return,
                }
            };
            let _ = tx.send(start(conns.into_iter().flatten().collect(), 0, peer)).await;
        });
    }
}

/// A link over its stripes: frames go through `PENDING` bytes to whichever stripe takes them.
fn start(conns: Vec<Box<dyn Conn>>, side: u64, peer: Peer) -> Link {
    let (sink, frames) = tokio::io::duplex(PENDING);
    let (mut link, inlet) =
        Link::new(Out::Socket(Writer::new(Box::new(sink), None)), side, Faults::default());
    link.peer = peer;
    let (frames, (tx, rx)) = (Arc::new(tokio::sync::Mutex::new((frames, 0))), mpsc::channel(conns.len()));
    for conn in conns {
        let (read, write) = tokio::io::split(conn);
        tokio::spawn(send(write, frames.clone()));
        tokio::spawn(receive(read, tx.clone()));
    }
    drop(tx);
    tokio::spawn(async move {
        let Err(e) = carrier_unix::read(Joined::new(rx), &inlet, None, None).await;
        inlet.lost(&e.to_string());
    });
    link
}

/// Sends the link's next chunk on one stripe until the link's frames end or the stripe fails.
async fn send(mut w: impl AsyncWrite + Unpin, frames: Arc<tokio::sync::Mutex<(DuplexStream, u64)>>) {
    let mut chunk = vec![0; CHUNK_HEAD + CHUNK];
    loop {
        let (seq, n) = {
            let mut frames = frames.lock().await;
            let n = match frames.0.read(&mut chunk[CHUNK_HEAD..]).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            frames.1 += 1;
            (frames.1 - 1, n)
        };
        chunk[..8].copy_from_slice(&seq.to_le_bytes());
        chunk[8..CHUNK_HEAD].copy_from_slice(&(n as u32).to_le_bytes());
        if w.write_all(&chunk[..CHUNK_HEAD + n]).await.is_err() || w.flush().await.is_err() {
            return;
        }
    }
}

type Chunk = std::io::Result<(u64, Vec<u8>)>;

/// Hands one stripe's chunks to the link's reader, then the stripe's failure.
async fn receive(mut r: impl AsyncRead + Unpin, tx: mpsc::Sender<Chunk>) {
    loop {
        let chunk = next_chunk(&mut r).await;
        let failed = chunk.is_err();
        if tx.send(chunk).await.is_err() || failed {
            return;
        }
    }
}

async fn next_chunk(r: &mut (impl AsyncRead + Unpin)) -> Chunk {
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

/// The link's byte stream: the stripes' chunks in seq order; the first stripe failure ends it.
struct Joined {
    rx: mpsc::Receiver<Chunk>,
    held: BTreeMap<u64, Vec<u8>>,
    next: u64,
    chunk: Vec<u8>,
    at: usize,
}

impl Joined {
    fn new(rx: mpsc::Receiver<Chunk>) -> Joined {
        Joined { rx, held: BTreeMap::new(), next: 0, chunk: vec![], at: 0 }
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
                Some(Ok((seq, chunk))) => {
                    me.held.insert(seq, chunk);
                }
                Some(Err(e)) => return Poll::Ready(Err(e)),
                None => return Poll::Ready(Ok(())),
            }
        }
    }
}

/// Keepalive and user timeout for the link kind, no Nagle delay (frames are written whole), and at
/// most `CHUNK` unsent bytes.
pub(crate) fn options(tcp: &TcpStream, remote: bool) -> std::io::Result<()> {
    let (idle, interval, probes, timeout) = KEEPALIVE[remote as usize];
    let s = Duration::from_secs;
    let keepalive =
        socket2::TcpKeepalive::new().with_time(s(idle)).with_interval(s(interval)).with_retries(probes);
    let sock = socket2::SockRef::from(tcp);
    sock.set_tcp_nodelay(true)?;
    sock.set_tcp_notsent_lowat(CHUNK as u32)?;
    sock.set_tcp_keepalive(&keepalive)?;
    sock.set_tcp_user_timeout(Some(s(timeout)))
}

fn provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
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

/// The certificate chain and key, when `tls` holds them.
fn identity(tls: &Tls) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>> {
    if tls.cert.is_empty() {
        return Ok(None);
    }
    let chain = CertificateDer::pem_slice_iter(&tls.cert).collect::<Result<_, _>>().map_err(bad_tls)?;
    Ok(Some((chain, PrivateKeyDer::from_pem_slice(&tls.key).map_err(bad_tls)?)))
}

fn client_config(tls: &Tls) -> Result<ClientConfig> {
    provider();
    let builder = ClientConfig::builder().with_root_certificates(roots(&tls.ca)?);
    match identity(tls)? {
        Some((chain, key)) => builder.with_client_auth_cert(chain, key).map_err(bad_tls),
        None => Ok(builder.with_no_client_auth()),
    }
}

fn server_config(tls: &Tls) -> Result<ServerConfig> {
    provider();
    let (chain, key) = identity(tls)?.ok_or_else(|| bad_tls("a listener needs a certificate"))?;
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots(&tls.ca)?));
    let verifier = verifier.allow_unauthenticated().build().map_err(bad_tls)?;
    let builder = ServerConfig::builder().with_client_cert_verifier(verifier);
    builder.with_single_cert(chain, key).map_err(bad_tls)
}

/// The subject common name of a DER certificate: the string after the last CN attribute OID.
fn common_name(cert: &CertificateDer) -> Option<String> {
    const CN: [u8; 5] = [0x06, 0x03, 0x55, 0x04, 0x03];
    let at = cert.windows(CN.len()).rposition(|w| w == CN)? + CN.len();
    let (len, value) = (*cert.get(at + 1)? as usize, at + 2);
    let bytes = cert.get(value..value + len).filter(|_| len < 0x80)?;
    String::from_utf8(bytes.to_vec()).ok()
}

#[cfg(test)]
#[path = "tests/carrier_tcp.rs"]
mod tests;
