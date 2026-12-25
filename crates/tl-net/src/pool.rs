//! Each connection has its own dial and I/O task. The pool is consulted
//! once per logical stream and never on the frame path.
use super::{Carrier, Channel, Credit, Endpoint, Payload, PeerTicket, tls, wire};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tl_core::{Digest, Hash, Result, invalid, runtime};
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;

#[derive(Clone)]
struct Connection {
    protocol: Hash,
    windows: Vec<Credit>,
}

/// Both peers supply the same ordered list of authorized streams. Stream i
/// stays on connection i % connections, regardless of TCP arrival order.
#[derive(Clone)]
pub struct PoolLayout {
    sockets: Vec<Connection>,
    streams: usize,
}

impl PoolLayout {
    /// The budget covers the sum of all windows in one direction. Account
    /// for the reverse direction and other pools separately at the node.
    pub fn new(connections: usize, windows: &[Credit], budget: Credit) -> Result<Self> {
        if connections == 0 || connections > windows.len() {
            return Err(invalid("expected one or more streams per connection"));
        }
        let protocol = wire::protocol(windows)?;
        let mut left = budget;
        for window in windows {
            if window.frames > left.frames || window.bytes > left.bytes {
                return Err(invalid("stream windows exceed pool budget"));
            }
            left.frames -= window.frames;
            left.bytes -= window.bytes;
        }
        // Include the complete layout even when two sockets have identical
        // windows. An ordinary single-session handshake cannot join a pool.
        let sockets = (0..connections)
            .map(|index| {
                let mut digest = Digest::new("tl-net/pool/1");
                digest.add(protocol.as_bytes());
                digest.add(&(connections as u64).to_be_bytes());
                digest.add(&(index as u64).to_be_bytes());
                let windows = windows.iter().skip(index).step_by(connections).copied().collect();
                Connection { protocol: digest.finish(), windows }
            })
            .collect();
        Ok(Self { sockets, streams: windows.len() })
    }

    /// Bind one set of lazy dials to an immutable peer, grant and resume scope.
    pub fn outgoing(self, endpoint: Endpoint, ticket: PeerTicket<Hash>, scope: Hash) -> OutgoingPool {
        let sessions = (0..self.sockets.len()).map(|_| AsyncMutex::new(Session::Idle)).collect();
        let dialer = Arc::new(Dialer { endpoint, ticket, scope, layout: self });
        OutgoingPool { dialer, sessions }
    }

    /// Create once per authorized grant. Share it across concurrent accepts.
    pub fn incoming(self, endpoint: Endpoint, expected_client: Hash, scope: Hash) -> IncomingPool {
        let pending = self.sockets.iter().enumerate().map(|(i, s)| (s.protocol.clone(), i)).collect();
        IncomingPool { endpoint, expected_client, scope, layout: self, pending: Mutex::new(pending) }
    }
}

struct Dialer {
    endpoint: Endpoint,
    ticket: PeerTicket<Hash>,
    scope: Hash,
    layout: PoolLayout,
}

enum Session {
    Idle,
    Dialing(JoinHandle<Result<Vec<Channel<Payload>>>>),
    Ready(Result<Vec<Option<Channel<Payload>>>>),
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Self::Dialing(task) = self {
            task.abort();
        }
    }
}

/// Share this pool across tasks. Only the first open on each socket dials.
pub struct OutgoingPool {
    dialer: Arc<Dialer>,
    sessions: Vec<AsyncMutex<Session>>,
}

impl OutgoingPool {
    /// Claim one authorized stream exactly once. Concurrent opens on the same
    /// socket share the handshake. Keep the channel for repeated sends.
    /// A failed dial stays failed until a new grant authorizes recovery.
    pub async fn open(&self, stream: usize) -> Result<Channel<Payload>> {
        if stream >= self.dialer.layout.streams {
            return Err(invalid("stream outside pool layout"));
        }
        let count = self.sessions.len();
        let index = stream % count;
        // A cancelled waiter releases this socket's lock. The pool retains
        // the in-flight handshake even if the peer already admitted the dial.
        let mut session = self.sessions[index].lock().await;
        if matches!(*session, Session::Idle) {
            let dialer = self.dialer.clone();
            *session = Session::Dialing(tokio::spawn(async move {
                let socket = &dialer.layout.sockets[index];
                dialer.endpoint.dial(&dialer.ticket, &dialer.scope, &socket.windows, &socket.protocol).await
            }));
        }
        if let Session::Dialing(task) = &mut *session {
            let result = task.await.map_err(runtime).and_then(|result| result);
            *session = Session::Ready(result.map(|channels| channels.into_iter().map(Some).collect()));
        }
        let Session::Ready(result) = &mut *session else { unreachable!() };
        tls::check_expiry(self.dialer.ticket.expires_at_s)?;
        let channel = result.as_mut().map_err(|error| error.clone())?[stream / count]
            .take()
            .ok_or_else(|| invalid("pool stream already claimed"))?;
        drop(session);
        if let Some(error) = &channel.link.state.lock().unwrap().error {
            return Err(error.clone());
        }
        Ok(channel)
    }
}

/// Admission state for a single peer and grant, shared by all accept tasks.
pub struct IncomingPool {
    endpoint: Endpoint,
    expected_client: Hash,
    scope: Hash,
    layout: PoolLayout,
    pending: Mutex<HashMap<Hash, usize>>,
}

impl IncomingPool {
    /// Accept one socket. Return global stream indices alongside their
    /// channels so arrival order can never change the stream mapping.
    pub async fn accept(&self, socket: TcpStream, route: Carrier) -> Result<Vec<(usize, Channel<Payload>)>> {
        socket.set_nodelay(true).map_err(tl_core::runtime)?;
        let (index, channels) = self
            .endpoint
            .admit(socket, &self.expected_client, &self.scope, route, |proof| {
                let protocol = std::str::from_utf8(proof).map_err(|_| invalid("invalid pool handshake"))?;
                // Consume only after verifying the client and ticket, but before
                // confirming admission. Lost confirmations require explicit recovery.
                let index = self
                    .pending
                    .lock()
                    .unwrap()
                    .remove(protocol)
                    .ok_or_else(|| invalid("duplicate connection or pool layout mismatch"))?;
                Ok((index, self.layout.sockets[index].windows.as_slice()))
            })
            .await?;
        Ok(channels
            .into_iter()
            .enumerate()
            .map(|(i, channel)| (index + i * self.layout.sockets.len(), channel))
            .collect())
    }
}
