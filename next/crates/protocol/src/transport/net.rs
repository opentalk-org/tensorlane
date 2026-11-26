//! Dialing and listening. Every connection starts with a `Hello` each way; the accepting
//! side checks the peer, picks the fastest transport both support and names it in its
//! reply, or answers with an `Error` alone.

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::{BodyKind, HELLO_MAX, Message, PROTOCOL, decode_raw, encode_raw};
use arrow_buffer::Buffer;
use fg_core::{Error, Result};
use rustls::{ClientConfig, ServerConfig};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::Semaphore;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::transport::conn::{Conn, Remote, TransportKind};
use crate::transport::liveness::{DEAD_PEER, watch};

/// Maximum duration for a TLS handshake or initial `Hello` exchange.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum concurrent in-progress handshakes per listener.
const MAX_CONCURRENT_HANDSHAKES: usize = 256;
/// Backoff after an `accept()` error (e.g. `EMFILE`) so we never spin at 100% CPU.
const ACCEPT_ERR_BACKOFF: Duration = Duration::from_millis(50);

fn map_handshake_io(context: &str, e: std::io::Error) -> Error {
    if matches!(
        e.kind(),
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof
            | ErrorKind::NotConnected
            | ErrorKind::TimedOut
    ) {
        Error::transient(None, format!("{context}: {e}"))
    } else {
        Error::Protocol(format!("{context}: {e}"))
    }
}

/// Where a process listens: `unix:///path/to.sock` or `fg://host:port` (TCP with TLS).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Address {
    Unix(PathBuf),
    Tcp { host: String, port: u16 },
}

impl Address {
    pub fn parse(s: &str) -> Result<Address> {
        if let Some(p) = s.strip_prefix("unix://") {
            return Ok(Address::Unix(PathBuf::from(p)));
        }
        let rest = s
            .strip_prefix("fg://")
            .ok_or_else(|| Error::Definition(format!("address {s:?} is not fg://host:port")))?;
        let (host, port) = rest
            .rsplit_once(':')
            .ok_or_else(|| Error::Definition(format!("address {s:?} has no port")))?;
        let port = port
            .parse()
            .map_err(|_| Error::Definition(format!("bad port in {s:?}")))?;
        Ok(Address::Tcp {
            host: host.to_string(),
            port,
        })
    }
}

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Address::Unix(p) => write!(f, "unix://{}", p.display()),
            Address::Tcp { host, port } => write!(f, "fg://{host}:{port}"),
        }
    }
}

fn hello_parts(m: &Message) -> Result<(&[String], &str)> {
    match m {
        Message::Hello {
            transports, host, ..
        } => Ok((transports, host)),
        other => Err(Error::Protocol(format!(
            "expected Hello, got {}",
            other.name()
        ))),
    }
}

fn with_transports(mut m: Message, list: Vec<String>) -> Message {
    if let Message::Hello { transports, .. } = &mut m {
        *transports = list;
    }
    m
}

/// The transports this process offers a peer at `addr`.
fn offered(addr: &Address) -> Result<Vec<String>> {
    let offered: Vec<String> = crate::transport::conn::supported()
        .into_iter()
        .filter(|k| match addr {
            Address::Unix(_) => matches!(k, TransportKind::Shm | TransportKind::Unix),
            Address::Tcp { .. } => *k == TransportKind::Tcp,
        })
        .map(|k| k.as_str().to_string())
        .collect();
    if offered.is_empty() {
        return Err(Error::Protocol(format!(
            "no transport allowed for {addr} (FG_TRANSPORTS)"
        )));
    }
    Ok(offered)
}

/// Dial `addr`, introduce this process with `hello` and settle the transport. Returns the
/// connection and the peer's `Hello`.
pub async fn dial(
    addr: &Address,
    hello: Message,
    tls: Option<Arc<ClientConfig>>,
) -> Result<(Conn, Message)> {
    let offered = offered(addr)?;
    let stream = match addr {
        Address::Unix(path) => {
            let s = connect_unix(path)
                .await
                .map_err(|e| Error::transient(None, format!("connecting to {addr}: {e}")))?;
            Box::new(s) as Stream
        }
        Address::Tcp { host, .. } => {
            let tls = tls.ok_or_else(|| {
                Error::Protocol(format!("{addr} needs TLS: no cluster certificate known"))
            })?;
            let tcp = connect_tcp(addr).await?;
            secure(tcp, host, tls, addr).await?
        }
    };
    introduce(stream, addr, with_transports(hello, offered)).await
}

/// Dial `to` through the relay at `relay` (the coordinator), which passes the bytes of the
/// connection to `to` once it accepts `relay_hello`. TLS with `to` runs inside the relayed
/// bytes, so the relay reads none of them.
pub async fn dial_through(
    relay: &Address,
    relay_hello: Message,
    to: &Address,
    hello: Message,
    tls: Arc<ClientConfig>,
) -> Result<(Conn, Message)> {
    let Address::Tcp { host, .. } = to else {
        return Err(Error::Protocol(format!(
            "{to} is not reached through a relay"
        )));
    };
    let mut stream = match relay {
        Address::Unix(path) => Box::new(
            connect_unix(path)
                .await
                .map_err(|e| Error::transient(None, format!("connecting to {relay}: {e}")))?,
        ) as Stream,
        Address::Tcp { host, .. } => {
            secure(connect_tcp(relay).await?, host, tls.clone(), relay).await?
        }
    };
    let relay_hello = with_transports(relay_hello, offered(relay)?);
    tokio::time::timeout(HANDSHAKE_TIMEOUT, write_message(&mut stream, &relay_hello))
        .await
        .map_err(|_| Error::transient(None, format!("relay {relay} timed out during Hello")))??;
    let relay_reply = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_message(&mut stream))
        .await
        .map_err(|_| Error::transient(None, format!("relay {relay} timed out during Hello")))??;
    match relay_reply {
        Some(m @ Message::Error { .. }) => {
            return Err(m.as_error().expect("an Error message"));
        }
        Some(Message::Hello { .. }) => {}
        Some(other) => {
            return Err(Error::Protocol(format!(
                "relay {relay} answered {}",
                other.name()
            )));
        }
        None => {
            return Err(Error::transient(
                None,
                format!("{relay} closed during Hello"),
            ));
        }
    }
    let stream = secure(stream, host, tls, to).await?;
    introduce(stream, to, with_transports(hello, offered(to)?)).await
}

async fn connect_tcp(addr: &Address) -> Result<TcpStream> {
    let Address::Tcp { host, port } = addr else {
        return Err(Error::Protocol(format!("{addr} is not a TCP address")));
    };
    let tcp = tokio::time::timeout(DEAD_PEER, TcpStream::connect((host.as_str(), *port)))
        .await
        .map_err(|_| {
            Error::transient(
                None,
                format!("connecting to {addr}: no answer in {DEAD_PEER:?}"),
            )
        })?
        .map_err(|e| Error::transient(None, format!("connecting to {addr}: {e}")))?;
    tcp.set_nodelay(true)?;
    watch(&tcp)?;
    Ok(tcp)
}

async fn secure<S>(s: S, host: &str, tls: Arc<ClientConfig>, addr: &Address) -> Result<Stream>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let name = crate::transport::tls::server_name(host)?;
    let stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, TlsConnector::from(tls).connect(name, s))
        .await
        .map_err(|_| {
            Error::transient(
                None,
                format!("TLS handshake with {addr} timed out in {HANDSHAKE_TIMEOUT:?}"),
            )
        })?
        .map_err(|e| map_handshake_io(&format!("TLS with {addr}"), e))?;
    Ok(Box::new(stream))
}

/// Send `hello` on a fresh stream and settle the transport the peer chose.
pub(crate) async fn introduce(
    mut stream: Stream,
    addr: &Address,
    hello: Message,
) -> Result<(Conn, Message)> {
    let sent = std::time::Instant::now();
    tokio::time::timeout(HANDSHAKE_TIMEOUT, write_message(&mut stream, &hello))
        .await
        .map_err(|_| Error::transient(None, format!("{addr} timed out sending Hello")))??;
    let reply = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_message(&mut stream))
        .await
        .map_err(|_| Error::transient(None, format!("{addr} timed out during Hello")))??
        .ok_or_else(|| Error::transient(None, format!("{addr} closed during Hello")))?;
    if let Some(e) = reply.as_error() {
        return Err(e);
    }
    let (chosen, _) = hello_parts(&reply)?;
    let kind = chosen
        .first()
        .and_then(|s| TransportKind::parse(s))
        .ok_or_else(|| Error::Protocol("peer chose no transport".into()))?;
    tracing::debug!(%addr, transport = kind.as_str(), "FGP connection");
    let mut conn = Conn::over_stream(stream, kind);
    // The dialer's first rtt sample (spec 3.1).
    conn.rtt = Some(sent.elapsed());
    conn.trace_hello("send", &hello);
    conn.trace_hello("recv", &reply);
    Ok((conn, reply))
}

/// A connection's bytes before its transport is settled.
pub(crate) type Stream = Box<dyn ByteStream>;

pub(crate) trait ByteStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> ByteStream for T {}

/// One message without a body, read byte-exact so nothing after it is consumed.
async fn read_message(s: &mut Stream) -> Result<Option<Message>> {
    let mut len = [0u8; 4];
    match s.read_exact(&mut len).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_le_bytes(len) as usize;
    if len > HELLO_MAX {
        return Err(Error::Protocol(format!("a {len}-byte Hello")));
    }
    let mut bytes = vec![0; len];
    s.read_exact(&mut bytes).await?;
    Ok(Some(decode_raw(Buffer::from_vec(bytes))?.message))
}

async fn write_message(s: &mut Stream, m: &Message) -> Result<()> {
    s.write_all(&encode_raw(m, BodyKind::None, 0)?).await?;
    s.flush().await?;
    Ok(())
}

async fn connect_unix(path: &Path) -> std::io::Result<UnixStream> {
    let (short, _dir) = sun_path(path)?;
    UnixStream::connect(short).await
}

/// `path` as `bind` and `connect` take it. `sun_path` holds 107 bytes and a NUL, so a longer
/// path goes through its open directory, `/proc/self/fd/<fd>/<name>`, while the returned
/// `File` stays open.
fn sun_path(path: &Path) -> std::io::Result<(PathBuf, Option<std::fs::File>)> {
    if path.as_os_str().len() < 108 {
        return Ok((path.to_path_buf(), None));
    }
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else {
        return Ok((path.to_path_buf(), None));
    };
    let dir = std::fs::File::open(dir)?;
    let short = Path::new("/proc/self/fd")
        .join(std::os::fd::AsRawFd::as_raw_fd(&dir).to_string())
        .join(name);
    Ok((short, Some(dir)))
}

/// A listening socket.
pub enum Listener {
    Unix(UnixListener, PathBuf),
    Tcp(TcpListener, TlsAcceptor),
}

impl Listener {
    pub fn unix(path: PathBuf) -> Result<Listener> {
        let _ = std::fs::remove_file(&path);
        if let Some(d) = path.parent() {
            std::fs::create_dir_all(d)?;
        }
        let (short, _dir) = sun_path(&path)?;
        Ok(Listener::Unix(UnixListener::bind(short)?, path))
    }

    pub async fn tcp(bind: &str, tls: Arc<ServerConfig>) -> Result<Listener> {
        let l = TcpListener::bind(bind)
            .await
            .map_err(|e| Error::Protocol(format!("listening on {bind}: {e}")))?;
        Ok(Listener::Tcp(l, TlsAcceptor::from(tls)))
    }

    /// The address peers dial; `public_host` replaces a wildcard bind address.
    pub fn address(&self, public_host: &str) -> Result<Address> {
        Ok(match self {
            Listener::Unix(_, p) => Address::Unix(p.clone()),
            Listener::Tcp(l, _) => {
                let a = l.local_addr()?;
                let host = if a.ip().is_unspecified() {
                    public_host.to_string()
                } else {
                    a.ip().to_string()
                };
                Address::Tcp {
                    host,
                    port: a.port(),
                }
            }
        })
    }

    /// Accept connections forever; each runs `handler(incoming)` in its own task once the
    /// peer's `Hello` arrived. The handler checks the peer, then accepts (this process's
    /// `hello` goes back) or refuses (only an `Error` goes back).
    pub fn serve<F, Fut>(self, hello: Message, handler: F) -> tokio::task::JoinHandle<()>
    where
        F: Fn(Incoming) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let handshakes = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
        tokio::spawn(async move {
            loop {
                let conn = match &self {
                    Listener::Unix(l, _) => match l.accept().await {
                        Ok((s, _)) => Pending::Unix(s),
                        Err(e) => {
                            tracing::warn!("accept: {e}");
                            tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                            continue;
                        }
                    },
                    Listener::Tcp(l, acc) => match l.accept().await {
                        Ok((s, _)) => Pending::Tcp(s, acc.clone()),
                        Err(e) => {
                            tracing::warn!("accept: {e}");
                            tokio::time::sleep(ACCEPT_ERR_BACKOFF).await;
                            continue;
                        }
                    },
                };
                let Ok(permit) = handshakes.clone().acquire_owned().await else {
                    break;
                };
                let (handler, hello) = (handler.clone(), hello.clone());
                tokio::spawn(async move {
                    let res = handshake(conn, hello).await;
                    drop(permit);
                    match res {
                        Ok(incoming) => handler(incoming).await,
                        Err(e) => tracing::debug!("rejected connection: {e}"),
                    }
                });
            }
        })
    }
}

pub(crate) enum Pending {
    Unix(UnixStream),
    Tcp(TcpStream, TlsAcceptor),
}

/// An accepted connection whose peer sent its `Hello` and has not been answered yet.
pub struct Incoming {
    stream: Stream,
    remote: Remote,
    peer: Message,
    reply: Message,
    chosen: TransportKind,
}

impl Incoming {
    /// The peer's `Hello`.
    pub fn hello(&self) -> &Message {
        &self.peer
    }

    pub fn remote(&self) -> &Remote {
        &self.remote
    }

    /// Sets the session id in the answering `Hello` for TCP connections (spec 3.9).
    pub fn with_session(mut self, session: String) -> Self {
        if self.chosen == TransportKind::Tcp
            && let Message::Hello { session: s, .. } = &mut self.reply
        {
            *s = Some(session);
        }
        self
    }

    /// Answer with this process's `Hello` and settle the transport. Returns the connection
    /// and the peer's `Hello`.
    pub async fn accept(mut self) -> Result<(Conn, Message)> {
        write_message(&mut self.stream, &self.reply).await?;
        let mut conn = Conn::over_stream(self.stream, self.chosen);
        conn.remote = self.remote;
        conn.trace_hello("recv", &self.peer);
        conn.trace_hello("send", &self.reply);
        tracing::debug!(transport = self.chosen.as_str(), "FGP connection accepted");
        Ok((conn, self.peer))
    }

    /// Answer with `e` alone and close: the peer learns nothing about this process.
    pub async fn refuse(mut self, e: Error) {
        let refusal = Message::error(0, &e);
        let _ = write_message(&mut self.stream, &refusal).await;
    }

    /// Relay the connection to `to`: once `to` answers TCP, this process's `Hello` goes back
    /// and every later byte passes unread both ways until either side closes.
    pub async fn pass_through(mut self, to: &Address) -> Result<()> {
        let mut node = match connect_tcp(to).await {
            Ok(s) => s,
            Err(e) => {
                let text = e.to_string();
                self.refuse(e).await;
                return Err(Error::Protocol(text));
            }
        };
        write_message(&mut self.stream, &self.reply).await?;
        tokio::io::copy_bidirectional(&mut self.stream, &mut node).await?;
        Ok(())
    }
}

pub(crate) async fn handshake(p: Pending, hello: Message) -> Result<Incoming> {
    let (mut stream, kind, remote) = match p {
        Pending::Unix(s) => (
            Box::new(s) as Stream,
            TransportKind::Unix,
            Remote::default(),
        ),
        Pending::Tcp(s, acc) => {
            s.set_nodelay(true)?;
            watch(&s)?;
            let addr = s.peer_addr().ok();
            let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, acc.accept(s))
                .await
                .map_err(|_| {
                    Error::transient(
                        None,
                        format!("TLS accept timed out in {HANDSHAKE_TIMEOUT:?}"),
                    )
                })?
                .map_err(|e| map_handshake_io("TLS", e))?;
            let cert = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .map(|c| c.to_vec());
            (
                Box::new(tls) as Stream,
                TransportKind::Tcp,
                Remote { addr, cert },
            )
        }
    };
    let first = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_message(&mut stream))
        .await
        .map_err(|_| Error::transient(None, format!("Hello timed out in {HANDSHAKE_TIMEOUT:?}")))??
        .ok_or_else(|| Error::transient(None, "closed before Hello"))?;
    let (offered, peer_host) = hello_parts(&first)?;
    let (_, our_host) = hello_parts(&hello)?;
    let ours = crate::transport::conn::supported();
    let chosen = if kind == TransportKind::Tcp {
        TransportKind::Tcp
    } else if peer_host == our_host
        && ours.contains(&TransportKind::Shm)
        && offered.iter().any(|t| t == "shm")
    {
        TransportKind::Shm
    } else {
        TransportKind::Unix
    };
    if !offered.iter().any(|t| t == chosen.as_str()) {
        return Err(Error::Protocol(format!(
            "peer offers {offered:?}, none usable here"
        )));
    }
    Ok(Incoming {
        stream,
        remote,
        peer: first,
        reply: with_transports(hello, vec![chosen.as_str().to_string()]),
        chosen,
    })
}

/// Raises RLIMIT_NOFILE soft → hard (spec 3.10: k_open connections per peer); returns
/// (soft, hard) after.
#[allow(unsafe_code)]
pub fn raise_nofile() -> Result<(u64, u64)> {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes one rlimit into `lim`, which is valid for writes.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    if lim.rlim_cur < lim.rlim_max {
        lim.rlim_cur = lim.rlim_max;
        // SAFETY: setrlimit reads one rlimit from `lim`, which outlives the call.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
    }
    Ok((lim.rlim_cur, lim.rlim_max))
}

/// The `Hello` of a client process (`fg` CLI, `_native`), built in one place so the spec
/// 3.34 fields are always filled. process and process_start are drawn once per process.
pub fn client_hello(role: &str, project: &str, token: Option<String>, language: &str) -> Message {
    static PROCESS: std::sync::OnceLock<(String, u64)> = std::sync::OnceLock::new();
    let (process, process_start) =
        PROCESS.get_or_init(|| (std::process::id().to_string(), crate::pipe::random_u64()));
    Message::Hello {
        process: process.clone(),
        role: role.to_string(),
        project: project.to_string(),
        worker: None,
        ops: Vec::new(),
        language: language.to_string(),
        resources: Default::default(),
        transports: crate::transport::conn::supported()
            .into_iter()
            .map(|k| k.as_str().to_string())
            .collect(),
        host: crate::transport::tls::hostname().unwrap_or_default(),
        labels: Vec::new(),
        listen: None,
        token,
        code: Default::default(),
        graphs: Vec::new(),
        protocol: PROTOCOL,
        process_start: *process_start,
        leases: Vec::new(),
        session: None,
        bulk: false,
    }
}
