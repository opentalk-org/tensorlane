//! Dialing and listening. Every connection starts with a `Hello` each way; the accepting
//! side checks the peer, picks the fastest transport both support and names it in its
//! reply, or answers with an `Error` alone.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::{BodyKind, Message, decode_raw, encode_raw};
use arrow_buffer::Buffer;
use fg_core::{Error, Result};
use rustls::{ClientConfig, ServerConfig};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::transport::conn::{Conn, Remote, TransportKind};
use crate::transport::liveness::{DEAD_PEER, watch};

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
            .ok_or_else(|| Error::Protocol(format!("address {s:?} is not fg://host:port")))?;
        let (host, port) = rest
            .rsplit_once(':')
            .ok_or_else(|| Error::Protocol(format!("address {s:?} has no port")))?;
        let port = port
            .parse()
            .map_err(|_| Error::Protocol(format!("bad port in {s:?}")))?;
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
                .map_err(|e| Error::Protocol(format!("connecting to {}: {e}", addr)))?;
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
                .map_err(|e| Error::Protocol(format!("connecting to {relay}: {e}")))?,
        ) as Stream,
        Address::Tcp { host, .. } => {
            secure(connect_tcp(relay).await?, host, tls.clone(), relay).await?
        }
    };
    let relay_hello = with_transports(relay_hello, offered(relay)?);
    write_message(&mut stream, &relay_hello).await?;
    match read_message(&mut stream).await? {
        Some(Message::Error { kind, message, .. }) => {
            return Err(Error::from_wire(&kind, &message));
        }
        Some(Message::Hello { .. }) => {}
        Some(other) => {
            return Err(Error::Protocol(format!(
                "relay {relay} answered {}",
                other.name()
            )));
        }
        None => return Err(Error::Protocol(format!("{relay} closed during Hello"))),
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
        .map_err(|_| Error::Protocol(format!("connecting to {addr}: no answer in {DEAD_PEER:?}")))?
        .map_err(|e| Error::Protocol(format!("connecting to {addr}: {e}")))?;
    tcp.set_nodelay(true)?;
    watch(&tcp)?;
    Ok(tcp)
}

async fn secure<S>(s: S, host: &str, tls: Arc<ClientConfig>, addr: &Address) -> Result<Stream>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let stream = TlsConnector::from(tls)
        .connect(crate::transport::tls::server_name(host)?, s)
        .await
        .map_err(|e| Error::Protocol(format!("TLS with {addr}: {e}")))?;
    Ok(Box::new(stream))
}

/// Send `hello` on a fresh stream and settle the transport the peer chose.
async fn introduce(mut stream: Stream, addr: &Address, hello: Message) -> Result<(Conn, Message)> {
    write_message(&mut stream, &hello).await?;
    let reply = read_message(&mut stream)
        .await?
        .ok_or_else(|| Error::Protocol(format!("{addr} closed during Hello")))?;
    if let Message::Error { kind, message, .. } = &reply {
        return Err(Error::from_wire(kind, message));
    }
    let (chosen, _) = hello_parts(&reply)?;
    let kind = chosen
        .first()
        .and_then(|s| TransportKind::parse(s))
        .ok_or_else(|| Error::Protocol("peer chose no transport".into()))?;
    tracing::debug!(%addr, transport = kind.as_str(), "FGP connection");
    let conn = Conn::over_stream(stream, kind);
    conn.trace_hello("send", &hello);
    conn.trace_hello("recv", &reply);
    Ok((conn, reply))
}

/// A connection's bytes before its transport is settled.
type Stream = Box<dyn ByteStream>;

trait ByteStream: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> ByteStream for T {}

/// The largest `Hello` read: it arrives before the peer is checked.
const HELLO_MAX: usize = 1 << 20;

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
    s.write_all(&encode_raw(m, BodyKind::None, &[])?).await?;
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
        tokio::spawn(async move {
            loop {
                let conn = match &self {
                    Listener::Unix(l, _) => match l.accept().await {
                        Ok((s, _)) => Pending::Unix(s),
                        Err(e) => {
                            tracing::warn!("accept: {e}");
                            continue;
                        }
                    },
                    Listener::Tcp(l, acc) => match l.accept().await {
                        Ok((s, _)) => Pending::Tcp(s, acc.clone()),
                        Err(e) => {
                            tracing::warn!("accept: {e}");
                            continue;
                        }
                    },
                };
                let (handler, hello) = (handler.clone(), hello.clone());
                tokio::spawn(async move {
                    match handshake(conn, hello).await {
                        Ok(incoming) => handler(incoming).await,
                        Err(e) => tracing::debug!("rejected connection: {e}"),
                    }
                });
            }
        })
    }
}

enum Pending {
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
        let refusal = Message::Error {
            seq: 0,
            kind: e.kind().into(),
            message: e.text(),
        };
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

async fn handshake(p: Pending, hello: Message) -> Result<Incoming> {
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
            let tls = acc
                .accept(s)
                .await
                .map_err(|e| Error::Protocol(format!("TLS: {e}")))?;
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
    let first = read_message(&mut stream)
        .await?
        .ok_or_else(|| Error::Protocol("closed before Hello".into()))?;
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
