//! Dialing and listening. Every connection starts with a `Hello` each way; the accepting
//! side checks the peer, picks the fastest transport both support and names it in its
//! reply, or answers with an `Error` alone.

use std::path::PathBuf;
use std::sync::Arc;

use fg_core::{Error, Result};
use fg_protocol::Message;
use rustls::{ClientConfig, ServerConfig};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::conn::{Conn, Remote, TransportKind};
use crate::liveness::{DEAD_PEER, watch};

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

/// Dial `addr`, introduce this process with `hello` and settle the transport. Returns the
/// connection and the peer's `Hello`.
pub async fn dial(
    addr: &Address,
    hello: Message,
    tls: Option<Arc<ClientConfig>>,
) -> Result<(Conn, Message)> {
    let offered: Vec<String> = crate::conn::supported()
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
    let hello = with_transports(hello, offered);
    let mut conn = match addr {
        Address::Unix(path) => {
            let s = UnixStream::connect(path)
                .await
                .map_err(|e| Error::Protocol(format!("connecting to {}: {e}", addr)))?;
            Conn::over_stream(s, TransportKind::Unix)
        }
        Address::Tcp { host, port } => {
            let tls = tls.ok_or_else(|| {
                Error::Protocol(format!("{addr} needs TLS: no cluster certificate known"))
            })?;
            let tcp = tokio::time::timeout(DEAD_PEER, TcpStream::connect((host.as_str(), *port)))
                .await
                .map_err(|_| {
                    Error::Protocol(format!("connecting to {addr}: no answer in {DEAD_PEER:?}"))
                })?
                .map_err(|e| Error::Protocol(format!("connecting to {addr}: {e}")))?;
            tcp.set_nodelay(true)?;
            watch(&tcp)?;
            let stream = TlsConnector::from(tls)
                .connect(crate::tls::server_name(host)?, tcp)
                .await
                .map_err(|e| Error::Protocol(format!("TLS with {addr}: {e}")))?;
            Conn::over_stream(stream, TransportKind::Tcp)
        }
    };
    conn.tx.send_message(hello).await?;
    let reply = conn
        .rx
        .recv()
        .await?
        .ok_or_else(|| Error::Protocol(format!("{addr} closed during Hello")))?;
    if let Message::Error { kind, message, .. } = &reply.message {
        return Err(Error::from_wire(kind, message));
    }
    let (chosen, _) = hello_parts(&reply.message)?;
    let kind = chosen
        .first()
        .and_then(|s| TransportKind::parse(s))
        .ok_or_else(|| Error::Protocol("peer chose no transport".into()))?;
    conn.settle(kind);
    tracing::debug!(%addr, transport = kind.as_str(), "FGP connection");
    Ok((conn, reply.message))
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
        Ok(Listener::Unix(UnixListener::bind(&path)?, path))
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
    conn: Conn,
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
        &self.conn.remote
    }

    /// Answer with this process's `Hello` and settle the transport. Returns the connection
    /// and the peer's `Hello`.
    pub async fn accept(mut self) -> Result<(Conn, Message)> {
        self.conn.tx.send_message(self.reply).await?;
        self.conn.settle(self.chosen);
        tracing::debug!(transport = self.chosen.as_str(), "FGP connection accepted");
        Ok((self.conn, self.peer))
    }

    /// Answer with `e` alone and close: the peer learns nothing about this process.
    pub async fn refuse(self, e: Error) {
        let _ = self
            .conn
            .tx
            .send_message(Message::Error {
                seq: 0,
                kind: e.kind().into(),
                message: e.text(),
            })
            .await;
    }
}

async fn handshake(p: Pending, hello: Message) -> Result<Incoming> {
    let mut conn = match p {
        Pending::Unix(s) => Conn::over_stream(s, TransportKind::Unix),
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
            let mut c = Conn::over_stream(tls, TransportKind::Tcp);
            c.remote = Remote { addr, cert };
            c
        }
    };
    let first = conn
        .rx
        .recv()
        .await?
        .ok_or_else(|| Error::Protocol("closed before Hello".into()))?;
    let (offered, peer_host) = hello_parts(&first.message)?;
    let (_, our_host) = hello_parts(&hello)?;
    let ours = crate::conn::supported();
    let chosen = if conn.kind == TransportKind::Tcp {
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
        conn,
        peer: first.message,
        reply: with_transports(hello, vec![chosen.as_str().to_string()]),
        chosen,
    })
}
