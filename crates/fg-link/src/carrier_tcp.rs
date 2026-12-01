//! The TCP+TLS carrier: one link striped over `Tls.stripes` connections (architecture §4).
//!
//! The dialer opens every stripe at once, runs TLS on each, then sends a 10-byte hello: the
//! link's random nonce (u64 LE), the stripe's index and the stripe count. The listener groups
//! stripes by nonce and starts the link once all have arrived; an incomplete group is dropped
//! after `JOIN`. Frames are the unix carrier's with bodies inline. Credit (64 MiB per stream,
//! 256 MiB per link) keeps a 150 ms link full up to about 3 Gbit/s per stream, so the sender never
//! waits on a round trip below that.
//!
//! The listener asks for a client certificate signed by `ca` but accepts none; the peer's token
//! is the common name of the certificate it presented, else the token the hello carries: with
//! bit 7 of the stripe count set, a u16 length and the token's bytes follow the 10 bytes.

use crate::stream::{Half, Item};
use crate::{Accept, Faults, Link, Listener, Out, Writer, carrier_unix, lost};
use fg_model::{Error, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// TLS material of a TCP carrier (PEM); `stripes` connections (1..=64) carry one link.
#[derive(Clone, Debug)]
pub struct Tls {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub stripes: u8,
    pub remote: bool,
    /// The dialer's token (`FG_TOKEN`), sent in each stripe's hello.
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

const HELLO: usize = 10;
/// The stripe count's flag for a token after the hello.
const TOKEN: u8 = 0x80;
const TOKEN_MAX: usize = 1024;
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
        let (nonce, n) = (RandomState::new().hash_one(Instant::now()), tls.stripes.clamp(1, 64));
        let token = tls.token.clone().unwrap_or_default().into_bytes();
        if token.len() > TOKEN_MAX {
            return Err(Error::Invalid(format!("a token is at most {TOKEN_MAX} bytes")));
        }
        let mut dials = JoinSet::new();
        for i in 0..n {
            let (connector, name, addr, token) =
                (connector.clone(), name.clone(), addr.to_owned(), token.clone());
            dials.spawn(async move {
                let tcp = TcpStream::connect(&addr).await.map_err(lost)?;
                options(&tcp, tls.remote).map_err(lost)?;
                let mut s = connector.connect(name, tcp).await.map_err(lost)?;
                let mut hello = nonce.to_le_bytes().to_vec();
                hello.extend([i, n | if token.is_empty() { 0 } else { TOKEN }]);
                if !token.is_empty() {
                    hello.extend((token.len() as u16).to_le_bytes().into_iter().chain(token));
                }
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
    /// hello carries `FG_TOKEN`. One stripe: whole messages go to one stripe and a stream reads in
    /// seq order, so at 150 ms a cold stripe's window held a 16 MiB answer for ~180 round trips.
    pub async fn dial_trusted(addr: &str) -> Result<Link> {
        let (ca, token) = (Tls::cluster_ca()?, std::env::var("FG_TOKEN").ok());
        Link::dial_tcp(addr, Tls { ca, cert: vec![], key: vec![], stripes: 1, remote: true, token }).await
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

/// Stripes of each link by nonce: when the first arrived, the stripes, and the peer's token and
/// certificate name.
type Groups =
    Arc<Mutex<HashMap<u64, (Instant, Vec<Option<Box<dyn Conn>>>, (Option<String>, Option<String>))>>>;

/// Accepts stripes until the socket fails, and sends each complete link.
async fn gather(socket: TcpListener, acceptor: TlsAcceptor, remote: bool, tx: mpsc::Sender<Link>) {
    let groups = Groups::default();
    while let Ok((tcp, from)) = socket.accept().await {
        groups.lock().unwrap().retain(|_, g| g.0.elapsed() < JOIN);
        let (acceptor, groups, tx) = (acceptor.clone(), groups.clone(), tx.clone());
        tokio::spawn(async move {
            let stripe = tokio::time::timeout(JOIN, async {
                options(&tcp, remote)?;
                let mut s = acceptor.accept(tcp).await?;
                let cert = s.get_ref().1.peer_certificates().and_then(|c| common_name(c.first()?));
                let mut hello = [0; HELLO];
                s.read_exact(&mut hello).await?;
                let mut token = vec![];
                if hello[9] & TOKEN != 0 {
                    let mut len = [0; 2];
                    s.read_exact(&mut len).await?;
                    token.resize((u16::from_le_bytes(len) as usize).min(TOKEN_MAX), 0);
                    s.read_exact(&mut token).await?;
                }
                let token = cert.clone().or_else(|| String::from_utf8(token).ok().filter(|t| !t.is_empty()));
                Ok::<_, std::io::Error>((s, hello, (token, cert)))
            });
            let Ok(Ok((s, hello, token))) = stripe.await else { return };
            let nonce = u64::from_le_bytes(hello[..8].try_into().unwrap());
            let (i, n) = (hello[8] as usize, (hello[9] & !TOKEN) as usize);
            let conns = {
                let mut groups = groups.lock().unwrap();
                let group = groups.entry(nonce).or_insert_with(|| (Instant::now(), vec![], token));
                group.1.resize_with(n, || None);
                if i >= n || group.1[i].replace(Box::new(s)).is_some() {
                    return drop(groups.remove(&nonce));
                }
                match group.1.iter().all(Option::is_some) {
                    true => groups.remove(&nonce).unwrap(),
                    false => return,
                }
            };
            let ((token, cert), addr) = (conns.2, from.to_string());
            let peer = Peer { token, cert, addr };
            let _ = tx.send(start(conns.1.into_iter().flatten().collect(), 0, peer)).await;
        });
    }
}

/// A link over its stripes, in stripe order.
fn start(conns: Vec<Box<dyn Conn>>, side: u64, peer: Peer) -> Link {
    let (reads, writes): (Vec<_>, Vec<_>) = conns.into_iter().map(tokio::io::split).unzip();
    let writes = writes.into_iter().map(|w| Box::new(w) as Box<dyn AsyncWrite + Send + Unpin>);
    let writer = Writer::new(writes.collect(), None);
    let (mut link, inlet) = Link::new(Out::Socket(writer), side, Faults::default());
    link.peer = peer;
    for r in reads {
        let inlet = inlet.clone();
        tokio::spawn(async move {
            let Err(e) = carrier_unix::read(r, &inlet, None, None).await;
            inlet.lost(&e.to_string());
        });
    }
    link
}

/// Keepalive and user timeout for the link kind, and no Nagle delay: frames are written whole.
pub(crate) fn options(tcp: &TcpStream, remote: bool) -> std::io::Result<()> {
    let (idle, interval, probes, timeout) = KEEPALIVE[remote as usize];
    let s = Duration::from_secs;
    let keepalive =
        socket2::TcpKeepalive::new().with_time(s(idle)).with_interval(s(interval)).with_retries(probes);
    let sock = socket2::SockRef::from(tcp);
    sock.set_tcp_nodelay(true)?;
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

/// A link's open streams. Stripe 0 carries every `Open`, but a stream's data may arrive first on
/// another stripe: items of a peer stream not yet opened wait in `early` until it opens, and
/// credit bounds them. Peer streams are tracked by open order (`k` of id `(k + 1) * 2 + side`).
#[derive(Default)]
pub(crate) struct Halves {
    pub(crate) open: HashMap<u64, Arc<Half>>,
    pub(crate) early: HashMap<u64, Vec<(u64, Item)>>,
    /// Peer streams `k` below `low`, and those in `above`, have opened.
    low: u64,
    above: BTreeSet<u64>,
}

impl Halves {
    pub(crate) fn opened(&self, id: u64) -> bool {
        let k = id / 2 - 1;
        k < self.low || self.above.contains(&k)
    }

    pub(crate) fn open_peer(&mut self, id: u64) -> Vec<(u64, Item)> {
        self.above.insert(id / 2 - 1);
        while self.above.remove(&self.low) {
            self.low += 1;
        }
        self.early.remove(&id).unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "tests/carrier_tcp.rs"]
mod tests;
