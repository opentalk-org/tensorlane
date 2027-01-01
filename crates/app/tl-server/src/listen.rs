//! Connections: over TCP with or without TLS, or on a socket that only processes of this user may use.
use std::fs::File;
use std::os::unix::net::UnixStream as StdStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use hyper::Request;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tl_core::{Error, Result, invalid, runtime};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;

use crate::server::Server;

const CONNECTIONS: usize = 4096;
/// For a handshake, and for the headers of each request.
const PATIENCE: Duration = Duration::from_secs(30);
/// For the answers that are under way when the server stops.
const GRACE: Duration = Duration::from_secs(10);

/// The certificate of the server, with the key that belongs to it.
#[derive(Clone)]
pub struct Tls(TlsAcceptor);

/// An address for the socket at `path`. The system limits addresses to 107 bytes, so a longer path goes through
/// its directory, which has to stay open for as long as this process uses the address.
#[cfg(target_os = "linux")]
pub fn short_address(path: &Path) -> std::io::Result<(PathBuf, Option<File>)> {
    use std::os::fd::AsRawFd;
    let (Some(dir), Some(name)) = (path.parent(), path.file_name()) else { return Ok((path.into(), None)) };
    if path.as_os_str().len() < 108 {
        return Ok((path.into(), None));
    }
    let dir = File::open(dir)?;
    Ok((Path::new("/proc/self/fd").join(dir.as_raw_fd().to_string()).join(name), Some(dir)))
}

/// An address for the socket at `path`. Nothing but the path itself leads to a socket here.
#[cfg(not(target_os = "linux"))]
pub fn short_address(path: &Path) -> std::io::Result<(PathBuf, Option<File>)> {
    whole_address(path).map(|address| (address, None))
}

/// `path`, if it fits into the 103 bytes that macOS and the BSDs have for the address of a socket.
#[cfg(any(test, not(target_os = "linux")))]
fn whole_address(path: &Path) -> std::io::Result<PathBuf> {
    let len = path.as_os_str().len();
    if len < 104 {
        return Ok(path.into());
    }
    let message = format!("the path of a socket may have 103 bytes here, and {} has {len}", path.display());
    Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, message))
}

/// Give `connect` a short address for the socket at `path`.
pub fn with_address<T>(path: &Path, connect: impl FnOnce(&Path) -> std::io::Result<T>) -> std::io::Result<T> {
    let (address, _open) = short_address(path)?;
    connect(&address)
}

/// Connect to the socket at `path`.
pub fn dial(path: &Path) -> std::io::Result<UnixStream> {
    let stream = with_address(path, |address| StdStream::connect(address))?;
    stream.set_nonblocking(true)?;
    UnixStream::from_std(stream)
}

/// Where a server listens.
pub enum Door {
    Tcp(TcpListener, Option<Tls>),
    /// Processes of other users are turned away.
    Unix(UnixListener),
}

/// How a request came.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Way {
    /// Over TLS.
    pub encrypted: bool,
    /// Nobody could read it on the way.
    pub private: bool,
}

/// Who uses the server now, and when it last had anybody.
pub(crate) struct Visits {
    open: AtomicUsize,
    started: Instant,
    /// Milliseconds after `started`.
    last: AtomicU64,
}

impl Way {
    /// How a request of a connection came. One that nobody can tell anything about gets the least trust.
    pub fn of<B>(request: &Request<B>) -> Self {
        request.extensions().get().copied().unwrap_or(Self { encrypted: false, private: false })
    }
}

impl Default for Visits {
    fn default() -> Self {
        Self { open: AtomicUsize::new(0), started: Instant::now(), last: AtomicU64::new(0) }
    }
}

/// One connection, until this is dropped.
struct Visit(Arc<Server>);

impl Visit {
    fn new(server: &Arc<Server>) -> Self {
        server.visits.open.fetch_add(1, Ordering::SeqCst);
        Self(server.clone())
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        let visits = &self.0.visits;
        let now = u64::try_from(visits.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        visits.last.store(now, Ordering::SeqCst);
        visits.open.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Tls {
    pub fn from_pem(certificates: &[u8], key: &[u8]) -> Result<Self> {
        let bad = |_| invalid("expected a certificate and its private key as PEM");
        let chain = CertificateDer::pem_slice_iter(certificates).collect::<std::result::Result<Vec<_>, _>>();
        let key = PrivateKeyDer::from_pem_slice(key).map_err(bad)?;
        #[expect(deprecated, reason = "post-quantum key exchange needs aws-lc-rs, which is not a dependency")]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(runtime)?
            .with_no_client_auth()
            .with_single_cert(chain.map_err(bad)?, key)
            .map_err(|_| invalid("the private key does not belong to the certificate"))?;
        Ok(Self(TlsAcceptor::from(Arc::new(config))))
    }

    /// For other listeners of the same host, such as gateways.
    pub fn acceptor(&self) -> TlsAcceptor {
        self.0.clone()
    }
}

/// Whether two processes belong to the same user.
fn same_user(theirs: u32, ours: u32) -> Result<()> {
    if theirs == ours {
        Ok(())
    } else {
        Err(Error::PermissionDenied("this socket is of another user".into()))
    }
}

/// Fail unless the process at the other end is one of this user.
pub fn check_peer(socket: &UnixStream) -> Result<()> {
    let peer = socket.peer_cred().map_err(runtime)?;
    same_user(peer.uid(), rustix::process::geteuid().as_raw())
}

/// A connection before its handshake.
enum Socket {
    Tcp(tokio::net::TcpStream, bool),
    Unix(UnixStream),
}

impl Door {
    async fn accept(&self) -> std::io::Result<Socket> {
        match self {
            Self::Tcp(listener, _) => {
                let (socket, from) = listener.accept().await?;
                // Answers come in small parts, each as soon as it is there.
                let _slower = socket.set_nodelay(true);
                Ok(Socket::Tcp(socket, from.ip().is_loopback()))
            }
            Self::Unix(listener) => listener.accept().await.map(|(socket, _)| Socket::Unix(socket)),
        }
    }

    fn tls(&self) -> Option<Tls> {
        match self {
            Self::Tcp(_, tls) => tls.clone(),
            Self::Unix(_) => None,
        }
    }
}

impl Server {
    /// Time without any connection.
    pub fn idle(&self) -> Duration {
        // A continuous run without a client still needs this process.
        if self.visits.open.load(Ordering::SeqCst) > 0 || self.continuous.running() {
            return Duration::ZERO;
        }
        let last = Duration::from_millis(self.visits.last.load(Ordering::SeqCst));
        self.visits.started.elapsed().saturating_sub(last)
    }

    /// Serve until `stop` ends, and then only finish what is under way.
    pub async fn serve(self: Arc<Self>, door: Door, stop: impl Future<Output = ()> + Send) -> Result<()> {
        let places = Arc::new(Semaphore::new(CONNECTIONS));
        let (closing, closed) = watch::channel(false);
        let mut connections = JoinSet::new();
        let mut stop = std::pin::pin!(stop);
        let tls = door.tls();
        loop {
            let accepted = async {
                let place = places.clone().acquire_owned().await.map_err(runtime)?;
                Ok::<_, Error>((place, door.accept().await))
            };
            let (place, socket) = tokio::select! {
                () = &mut stop => break,
                accepted = accepted => accepted?,
            };
            while connections.try_join_next().is_some() {}
            let Ok(socket) = socket else {
                // Out of file descriptors, or the client left already.
                sleep(Duration::from_millis(50)).await;
                continue;
            };
            let (server, tls, closed) = (self.clone(), tls.clone(), closed.clone());
            connections.spawn(async move {
                let _held = (place, Visit::new(&server));
                match (socket, tls) {
                    (Socket::Unix(socket), _) => {
                        if check_peer(&socket).is_ok() {
                            server.converse(socket, Way { encrypted: false, private: true }, closed).await;
                        }
                    }
                    (Socket::Tcp(socket, local), None) => {
                        server.converse(socket, Way { encrypted: false, private: local }, closed).await;
                    }
                    (Socket::Tcp(socket, _), Some(Tls(acceptor))) => {
                        if let Ok(Ok(socket)) = timeout(PATIENCE, acceptor.accept(socket)).await {
                            server.converse(socket, Way { encrypted: true, private: true }, closed).await;
                        }
                    }
                }
            });
        }
        drop(door);
        closing.send_replace(true);
        let rest = async { while connections.join_next().await.is_some() {} };
        // Continuous runs end first, since clients that follow one keep their connection until then.
        let _cut = timeout(GRACE, async { tokio::join!(self.continuous.close(), rest) }).await;
        Ok(())
    }

    async fn converse(
        self: Arc<Self>,
        socket: impl AsyncRead + AsyncWrite + Unpin + Send,
        way: Way,
        mut closed: watch::Receiver<bool>,
    ) {
        let service = service_fn(|mut request: Request<Incoming>| {
            let server = self.clone();
            request.extensions_mut().insert(way);
            async move { Ok::<_, std::convert::Infallible>(crate::http::route(&server, request).await) }
        });
        let mut connection = std::pin::pin!(
            http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(PATIENCE)
                .serve_connection(TokioIo::new(socket), service)
        );
        // A connection that breaks concerns only its client.
        tokio::select! {
            _broken = &mut connection => return,
            _ = closed.wait_for(|closed| *closed) => connection.as_mut().graceful_shutdown(),
        }
        let _broken = connection.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_processes_of_this_user_are_let_in() {
        let (near, _far) = UnixStream::pair().unwrap();
        check_peer(&near).unwrap();
        let own = rustix::process::geteuid().as_raw();
        assert!(matches!(same_user(own + 1, own), Err(Error::PermissionDenied(_))));
    }

    #[test]
    fn a_path_that_no_address_holds_is_an_error() {
        let path = |len: usize| PathBuf::from(format!("/{}", "s".repeat(len - 1)));
        assert_eq!(whole_address(&path(103)).unwrap(), path(103));
        let error = whole_address(&path(104)).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("103 bytes"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_socket_may_have_a_longer_path_than_the_system_allows() {
        let root = std::env::temp_dir().join(format!("tl-listen-{}", std::process::id()));
        let path = root.join("d".repeat(120)).join("socket");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let listener = with_address(&path, |address| UnixListener::bind(address)).unwrap();
        let (near, accepted) = (dial(&path).unwrap(), listener.accept().await);
        std::fs::remove_dir_all(&root).unwrap();
        check_peer(&near).unwrap();
        accepted.unwrap();
        assert_eq!(dial(&path).unwrap_err().kind(), std::io::ErrorKind::NotFound);
    }
}
