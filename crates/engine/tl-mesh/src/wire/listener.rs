//! Accepts connections of authenticated peers and routes their streams.
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::CertificateDer;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, runtime};
use tl_types::PeerId;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::connection::{Accepted, Connection, Incoming, accept_quic, accept_tcp};
use super::frame::{read_control, send_control};
use super::stream::{Reader, SendStream};
use super::tls::{Tls, check_name};

const HANDSHAKE: Duration = Duration::from_secs(10);
const PENDING_HANDSHAKES: usize = 256;

/// First message of every stream. A relay forwards streams whose `to` is not its own ID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Route {
    pub from: PeerId,
    pub to: PeerId,
    pub run_id: String,
}

/// One TCP and one UDP socket on the same port, for LAN and WAN peers.
pub struct PeerListener {
    pub(crate) tcp: TcpListener,
    pub(crate) udp: std::net::UdpSocket,
    addr: SocketAddr,
}

impl PeerListener {
    /// Port 0 picks a port that is free for both.
    pub async fn bind(addr: SocketAddr) -> Result<Self> {
        let mut attempts = if addr.port() == 0 { 16 } else { 1 };
        loop {
            attempts -= 1;
            let tcp = TcpListener::bind(addr).await.map_err(runtime)?;
            let addr = tcp.local_addr().map_err(runtime)?;
            match std::net::UdpSocket::bind(addr) {
                Ok(udp) => return Ok(Self { tcp, udp, addr }),
                Err(e) if attempts == 0 => return Err(runtime(e)),
                Err(_) => {}
            }
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

/// What a peer or a relay does with a routed stream.
pub(crate) trait Streams: Send + Sync + 'static {
    fn stream(&self, route: Route, out: SendStream, input: Reader) -> impl Future<Output = ()> + Send;
    /// A dialer that waits for streams.
    fn waiting(&self, peer: PeerId, connection: Connection);
}

/// Accept connections until the task is dropped. A stalled handshake delays nobody else.
pub(crate) async fn listen<S: Streams>(
    tls: Arc<Tls>,
    tcp: TcpListener,
    mut quic: Option<quinn::Endpoint>,
    streams: Arc<S>,
) {
    let pending = Arc::new(Semaphore::new(PENDING_HANDSHAKES));
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        let Ok(permit) = pending.clone().acquire_owned().await else { return };
        let next_quic = async {
            match &quic {
                Some(endpoint) => endpoint.accept().await,
                None => std::future::pending().await,
            }
        };
        let (tls, streams) = (tls.clone(), streams.clone());
        tokio::select! {
            socket = tcp.accept() => {
                let Ok((socket, _)) = socket else {
                    // Out of descriptors, most likely. Let some connections end first.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                connections.spawn(async move {
                    let accepted = timeout(HANDSHAKE, accept_tcp(&tls, socket)).await;
                    drop(permit);
                    match accepted {
                        Ok(Ok((Accepted::Forward(incoming), Some(certificate)))) => {
                            drain(serve(incoming, Some(certificate), streams).await).await;
                        }
                        Ok(Ok((Accepted::Reverse(peer, connection), _))) => streams.waiting(peer, connection),
                        _ => {}
                    }
                });
            }
            connecting = next_quic => {
                let Some(connecting) = connecting else {
                    // The endpoint is closed. TCP peers do not depend on it.
                    quic = None;
                    continue;
                };
                connections.spawn(async move {
                    let accepted = timeout(HANDSHAKE, accept_quic(connecting)).await;
                    drop(permit);
                    if let Ok(Ok((incoming, Some(certificate)))) = accepted {
                        drain(serve(incoming, Some(certificate), streams).await).await;
                    }
                });
            }
        }
    }
}

/// Run the streams of one connection. Their `from` must match `certificate`. `None` is for streams from
/// this peer's own relay, which has checked it. Returns what still runs when the connection ends: a request
/// that arrived is carried out, even if nobody waits for the answer.
pub(crate) async fn serve<S: Streams>(
    mut incoming: Incoming,
    certificate: Option<CertificateDer<'static>>,
    streams: Arc<S>,
) -> JoinSet<()> {
    let certificate = Arc::new(certificate);
    let mut running = JoinSet::new();
    while let Some((mut out, input)) = incoming.accept().await {
        while running.try_join_next().is_some() {}
        let (streams, certificate) = (streams.clone(), certificate.clone());
        running.spawn(async move {
            let mut input = Reader::new(input);
            let Ok(route) = read_control::<Route>(&mut input).await else { return };
            let checked = certificate.as_ref().as_ref().map_or(Ok(()), |c| check_name(c, &route.from));
            match checked {
                Ok(()) => streams.stream(route, out, input).await,
                Err(error) => refuse(&mut out, error).await,
            }
        });
    }
    running
}

pub(crate) async fn drain(mut running: JoinSet<()>) {
    while running.join_next().await.is_some() {}
}

/// Answer a stream with an error in place of its first reply.
pub(crate) async fn refuse(out: &mut SendStream, error: Error) {
    // The other side may be gone already, and then nobody is left to tell.
    if send_control(out, &Err::<(), _>(error)).await.is_ok() {
        let _ = out.finish();
    }
}
