//! Peer connections, tickets and bounded frame transport.
//! Transport implementations connect peers and exchange frames.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
mod control;
mod cuda;
pub use control::{
    Duplex, Socket, TlsAcceptor, acceptor, ca_pin, dial, read_control, session, tls_identity, write_control,
};
mod envelope;
mod executable;
pub use cuda::{
    CudaRef, DEVICE as CUDA_DEVICE, HOST as CUDA_HOST, REFERENCE as CUDA_REFERENCE,
    host_backed as cuda_host_backed,
};
pub use envelope::{
    key as envelope_key, open as open_envelope, random as random_bytes, seal as seal_envelope,
};
#[cfg(target_os = "linux")]
pub use envelope::{load as load_envelope_key, private_file};
pub use executable::{current_executable_id, executable_id};
mod flow;
#[cfg(target_os = "linux")]
mod local;
mod pool;
#[cfg(target_os = "linux")]
mod shared;
#[cfg(target_os = "linux")]
pub use local::HostSocket;
mod tls;
mod wire;
pub use wire::traffic;

pub use flow::{Channel, Received, in_process};
pub use pool::{IncomingPool, OutgoingPool, PoolLayout};
#[cfg(target_os = "linux")]
pub use shared::{Sealed, send_socket};
use tl_core::{Hash, Result};
pub use tls::{Endpoint, spki_pin, ticket_digest};

/// A handshake grant, never sent on each batch. Do not log bearer material.
pub struct PeerTicket<Peer> {
    pub peer: Peer,
    pub peer_addr: String,
    pub ca_pin: Hash,
    pub token: String,
    pub relay_fallback: Option<String>,
    pub expires_at_s: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Carrier {
    InProcess,
    Unix,
    Memfd,
    CudaIpc,
    Tls,
    Relay,
}

/// Maximum outstanding frames and payload bytes in one direction.
/// A stream has its own window in each direction, returned on buffer release.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct Credit {
    pub frames: u32,
    pub bytes: u64,
}

impl Credit {
    /// Reserve one complete frame atomically. A blocked send consumes no credit.
    pub fn reserve(&mut self, size: u64) -> bool {
        if self.frames == 0 || size > self.bytes {
            return false;
        }
        self.frames -= 1;
        self.bytes -= size;
        true
    }
}

/// Receive window of the node lane that also tunnels peer TLS records
/// through the server when no direct or dedicated relay link exists. At
/// 200 ms per hop, 32 MiB in flight sustains about 160 MB/s; the four-frame
/// control window would hold a tunnel near 1 MB/s.
pub const TUNNEL_WINDOW: Credit = Credit { frames: 32, bytes: 32 << 20 };

/// One batch per frame. A carrier can pass a local handle or IPC bytes.
/// Sending, reading and returning credit can proceed concurrently. Dropping
/// a pending operation does not consume any messages or credit. Dropping an
/// endpoint without finishing interrupts both directions.
pub trait PeerStream: Send + Sync {
    type Frame: Send;
    fn carrier(&self) -> Carrier;
    /// Close the sending half after all enqueued frames. Only explicit finish yields EOF.
    fn finish(&self) -> Result<()>;
    fn cancel(&self);
    /// Return after bounded admission. Delivery and durable progress are separate.
    fn send(&self, frame: Self::Frame) -> impl Future<Output = Result<()>> + Send;
    /// Keep the guard alive for as long as the consumer holds the buffer.
    /// EOF closes transport only. Application counts and digests are separate.
    fn receive(&self) -> impl Future<Output = Result<Option<Received<Self::Frame>>>> + Send;
}

pub trait Connect<Peer> {
    type Stream: PeerStream;
    fn open(
        &self,
        ticket: PeerTicket<Peer>,
        stream: &Hash,
    ) -> impl Future<Output = Result<Self::Stream>> + Send;
}

/// Socket data is opaque to transport. A byte frame is at most 256 MiB.
/// A sealed file spends credit for its entire length, not its descriptor.
pub enum Payload {
    Bytes(bytes::Bytes),
    #[cfg(target_os = "linux")]
    Shared(Sealed),
}

impl Payload {
    pub fn size(&self) -> u64 {
        match self {
            Self::Bytes(buf) => buf.len() as u64,
            #[cfg(target_os = "linux")]
            Self::Shared(file) => file.size(),
        }
    }
}

/// Attach a connected Unix socket after checking the OS peer credential.
/// The caller authorizes the operation and selects identical per-stream
/// windows on both ends. No remote request can allocate a new stream.
/// Run inside Tokio. The streams share one I/O task per socket.
#[cfg(unix)]
pub fn unix(socket: tokio::net::UnixStream, uid: u32, windows: &[Credit]) -> Result<Vec<Channel<Payload>>> {
    if socket.peer_cred().map_err(tl_core::runtime)?.uid() != uid {
        return Err(tl_core::Error::PermissionDenied("unexpected Unix peer".into()));
    }
    let (reader, writer) = socket.into_split();
    wire::start(reader, writer, Carrier::Unix, windows)
}
