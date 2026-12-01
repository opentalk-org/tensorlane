//! The TCP+TLS carrier: one TCP connection per link (architecture §4).
//!
//! The dialer runs TLS, then sends a hello: a u16 LE length and that many bytes of its token
//! (none: length 0). Frames are the unix carrier's with bodies inline. Credit (64 MiB per stream,
//! 256 MiB per link) keeps a 150 ms link full up to about 3 Gbit/s per stream, so the sender never
//! waits on a round trip below that. One connection, not stripes: whole messages on a stripe whose
//! window stayed cold held a stream's in-order data for ~180 RTT (16 MiB at 150 ms).
//!
//! The listener asks for a client certificate signed by `ca` but accepts none; the peer's token
//! is the common name of the certificate it presented, else the token the hello carries.

use crate::{Accept, Faults, Link, Listener, Out, Writer, carrier_unix, lost};
use fg_model::{Error, Result};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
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
/// How long a connection may take to say hello.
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
        let tcp = TcpStream::connect(addr).await.map_err(lost)?;
        options(&tcp, tls.remote).map_err(lost)?;
        let mut s = connector.connect(name, tcp).await.map_err(lost)?;
        let hello: Vec<u8> = (token.len() as u16).to_le_bytes().into_iter().chain(token).collect();
        s.write_all(&hello).await.map_err(lost)?;
        s.flush().await.map_err(lost)?;
        let peer = Peer { token: None, cert: None, addr: addr.to_owned() };
        Ok(start(Box::new(s), 1, peer))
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

/// The accept side of TCP links: a task that says hello on each connection and sends its link.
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

/// Accepts connections until the socket fails, and sends each one's link after its hello.
async fn gather(socket: TcpListener, acceptor: TlsAcceptor, remote: bool, tx: mpsc::Sender<Link>) {
    while let Ok((tcp, from)) = socket.accept().await {
        let (acceptor, tx) = (acceptor.clone(), tx.clone());
        tokio::spawn(async move {
            let hello = tokio::time::timeout(JOIN, async {
                options(&tcp, remote)?;
                let mut s = acceptor.accept(tcp).await?;
                let cert = s.get_ref().1.peer_certificates().and_then(|c| common_name(c.first()?));
                let mut len = [0; 2];
                s.read_exact(&mut len).await?;
                let mut token = vec![0; (u16::from_le_bytes(len) as usize).min(TOKEN_MAX)];
                s.read_exact(&mut token).await?;
                let token = cert.clone().or_else(|| String::from_utf8(token).ok().filter(|t| !t.is_empty()));
                Ok::<_, std::io::Error>((s, token, cert))
            });
            let Ok(Ok((s, token, cert))) = hello.await else { return };
            let peer = Peer { token, cert, addr: from.to_string() };
            let _ = tx.send(start(Box::new(s), 0, peer)).await;
        });
    }
}

/// A link over one connection.
fn start(conn: Box<dyn Conn>, side: u64, peer: Peer) -> Link {
    let (read, write) = tokio::io::split(conn);
    let (mut link, inlet) =
        Link::new(Out::Socket(Writer::new(Box::new(write), None)), side, Faults::default());
    link.peer = peer;
    tokio::spawn(async move {
        let Err(e) = carrier_unix::read(read, &inlet, None, None).await;
        inlet.lost(&e.to_string());
    });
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

#[cfg(test)]
#[path = "tests/carrier_tcp.rs"]
mod tests;
