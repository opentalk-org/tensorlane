//! Authenticated connections that carry many streams: HTTP/2 over TCP, or QUIC.
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{Request, Response};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use rustls::pki_types::CertificateDer;
use tl_core::{Result, runtime};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::frame::MAX_FRAGMENT;
use super::stream::{Broken, RecvStream, SendStream, Wire, lost};
use super::tls::{FORWARD, REVERSE, Tls, check_name, server_name};

/// A silent peer is lost after this long.
const SILENCE: Duration = Duration::from_secs(5);
const PROBE: Duration = Duration::from_secs(1);
const MAX_STREAMS: u32 = 4096;
/// Wider than any credit window, which is what really bounds a stream.
const STREAM_WINDOW: u32 = 1 << 30;
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;
const SEND_BUFFER: usize = 4 << 20;

/// The side of a connection that opens streams. QUIC connections accept them too.
#[derive(Clone)]
pub(crate) enum Connection {
    Tcp(h2::client::SendRequest<Bytes>),
    Quic(quinn::Connection),
}

impl Connection {
    /// Open a stream without waiting for the other side.
    pub async fn open(&self) -> Wire<(SendStream, RecvStream)> {
        match self {
            Self::Tcp(requests) => {
                let mut requests = requests.clone().ready().await?;
                let (response, out) = requests.send_request(Request::new(()), false)?;
                Ok((SendStream::Tcp(out), RecvStream::Opening(response)))
            }
            Self::Quic(connection) => {
                let (out, input) = connection.open_bi().await.map_err(lost)?;
                Ok((SendStream::Quic(out), RecvStream::Quic(input)))
            }
        }
    }
}

/// The side of a connection that accepts streams, and the certificate of its other side.
pub(crate) enum Incoming {
    Tcp(Box<h2::server::Connection<Box<dyn Io>, Bytes>>),
    Quic(quinn::Connection),
}

impl Incoming {
    /// The next stream, or `None` once the connection is closed.
    pub async fn accept(&mut self) -> Option<(SendStream, RecvStream)> {
        match self {
            Self::Tcp(connection) => loop {
                let (request, mut respond) = connection.accept().await?.ok()?;
                // Fails if the peer gave up on this stream already. The others go on.
                if let Ok(out) = respond.send_response(Response::new(()), false) {
                    return Some((SendStream::Tcp(out), RecvStream::Tcp(request.into_body())));
                }
            },
            Self::Quic(connection) => {
                let (out, input) = connection.accept_bi().await.ok()?;
                Some((SendStream::Quic(out), RecvStream::Quic(input)))
            }
        }
    }
}

pub(crate) trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

/// What a dialer turned out to be.
pub(crate) enum Accepted {
    /// It opens streams.
    Forward(Incoming),
    /// It waits for streams, under a name that its certificate proves.
    Reverse(String, Connection),
}

fn tune(socket: &TcpStream) -> std::io::Result<()> {
    use rustix::net::sockopt::{set_socket_keepalive, set_tcp_keepcnt, set_tcp_keepidle, set_tcp_keepintvl};
    socket.set_nodelay(true)?;
    set_socket_keepalive(socket, true)?;
    set_tcp_keepidle(socket, PROBE)?;
    set_tcp_keepintvl(socket, PROBE)?;
    set_tcp_keepcnt(socket, SILENCE.as_secs() as u32)?;
    // Keepalive probes stop while data is unacknowledged. Elsewhere that waits for the retransmissions to give up.
    #[cfg(target_os = "linux")]
    rustix::net::sockopt::set_tcp_user_timeout(socket, SILENCE.as_millis() as u32)?;
    Ok(())
}

async fn h2_client(io: impl AsyncRead + AsyncWrite + Send + Unpin + 'static) -> Wire<Connection> {
    let (requests, connection) = h2::client::Builder::new()
        .initial_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .max_frame_size(MAX_FRAGMENT as u32)
        .max_send_buffer_size(SEND_BUFFER)
        .enable_push(false)
        .handshake(io)
        .await?;
    // It ends with its last stream and handle, or reports the failure to all of them.
    tokio::spawn(connection);
    Ok(Connection::Tcp(requests))
}

async fn h2_server(io: Box<dyn Io>) -> Wire<Incoming> {
    let connection = h2::server::Builder::new()
        .initial_window_size(STREAM_WINDOW)
        .initial_connection_window_size(CONNECTION_WINDOW)
        .max_frame_size(MAX_FRAGMENT as u32)
        .max_send_buffer_size(SEND_BUFFER)
        .max_concurrent_streams(MAX_STREAMS)
        .handshake(io)
        .await?;
    Ok(Incoming::Tcp(Box::new(connection)))
}

/// Connect to `peer` and open streams to it.
pub(crate) async fn dial_tcp(tls: &Tls, peer: &str, addr: &str) -> Wire<Connection> {
    let socket = TcpStream::connect(addr).await.map_err(lost)?;
    tune(&socket).map_err(lost)?;
    let connector = TlsConnector::from(tls.forward.clone());
    h2_client(connector.connect(server_name(peer)?, socket).await.map_err(lost)?).await
}

/// Connect to a relay and accept the streams that it opens.
pub(crate) async fn dial_reverse(tls: &Tls, relay: &str, addr: &str) -> Wire<Incoming> {
    let socket = TcpStream::connect(addr).await.map_err(lost)?;
    tune(&socket).map_err(lost)?;
    let connector = TlsConnector::from(tls.reverse.clone());
    let mut io = connector.connect(server_name(relay)?, socket).await.map_err(lost)?;
    let name = tls.peer_id.as_bytes();
    let len = u8::try_from(name.len()).map_err(|_| Broken::Failed(runtime("peer ID is too long")))?;
    io.write_all(&[&[len], name].concat()).await.map_err(lost)?;
    io.flush().await.map_err(lost)?;
    h2_server(Box::new(io)).await
}

pub(crate) async fn accept_tcp(
    tls: &Tls,
    socket: TcpStream,
) -> Wire<(Accepted, Option<CertificateDer<'static>>)> {
    tune(&socket).map_err(lost)?;
    let mut io = TlsAcceptor::from(tls.server.clone()).accept(socket).await.map_err(lost)?;
    let session = io.get_ref().1;
    let certificate = session.peer_certificates().and_then(|chain| chain.first()).cloned();
    match session.alpn_protocol() {
        Some(FORWARD) => return Ok((Accepted::Forward(h2_server(Box::new(io)).await?), certificate)),
        Some(REVERSE) => {}
        _ => return Err(lost("the dialer speaks another protocol")),
    }
    let len = io.read_u8().await.map_err(lost)?;
    let mut name = vec![0; len.into()];
    io.read_exact(&mut name).await.map_err(lost)?;
    let name = String::from_utf8(name).map_err(lost)?;
    check_name(certificate.as_ref().ok_or_else(|| lost("no certificate"))?, &name)?;
    Ok((Accepted::Reverse(name, h2_client(io).await?), certificate))
}

/// One UDP socket that dials and accepts QUIC connections.
pub(crate) fn quic_endpoint(tls: &Tls, socket: std::net::UdpSocket) -> Result<quinn::Endpoint> {
    let mut transport = quinn::TransportConfig::default();
    transport
        .stream_receive_window(STREAM_WINDOW.into())
        .receive_window(CONNECTION_WINDOW.into())
        .send_window(STREAM_WINDOW.into())
        .max_concurrent_bidi_streams(MAX_STREAMS.into())
        .keep_alive_interval(Some(PROBE))
        .max_idle_timeout(Some(SILENCE.try_into().map_err(runtime)?));
    let transport = Arc::new(transport);
    let crypto = QuicServerConfig::try_from(tls.server.clone()).map_err(runtime)?;
    let mut server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    server.transport_config(transport.clone());
    let crypto = QuicClientConfig::try_from(tls.forward.clone()).map_err(runtime)?;
    let mut client = quinn::ClientConfig::new(Arc::new(crypto));
    client.transport_config(transport);
    let settings = quinn::EndpointConfig::default();
    let mut endpoint = quinn::Endpoint::new(settings, Some(server), socket, Arc::new(quinn::TokioRuntime))
        .map_err(runtime)?;
    endpoint.set_default_client_config(client);
    Ok(endpoint)
}

pub(crate) async fn dial_quic(endpoint: &quinn::Endpoint, peer: &str, addr: &str) -> Wire<Connection> {
    server_name(peer)?;
    let mut found = tokio::net::lookup_host(addr).await.map_err(lost)?;
    // An IPv4 socket cannot send to an IPv6 address, but the name may have both.
    let v6 = endpoint.local_addr().map_err(lost)?.is_ipv6();
    let addr = found.find(|addr| v6 || addr.is_ipv4());
    let addr = match addr.ok_or_else(|| lost("the name has no address that this socket can reach"))? {
        SocketAddr::V4(v4) if v6 => (v4.ip().to_ipv6_mapped(), v4.port()).into(),
        addr => addr,
    };
    let connecting = endpoint.connect(addr, peer).map_err(lost)?;
    Ok(Connection::Quic(connecting.await.map_err(lost)?))
}

pub(crate) async fn accept_quic(
    connecting: quinn::Incoming,
) -> Wire<(Incoming, Option<CertificateDer<'static>>)> {
    let connection = connecting.await.map_err(lost)?;
    let identity = connection.peer_identity().and_then(|chain| chain.downcast::<Vec<CertificateDer>>().ok());
    let certificate = identity.and_then(|chain| chain.first().cloned());
    Ok((Incoming::Quic(connection), certificate))
}
