//! Job delivery, progress and peer streams at process boundaries.
#![forbid(unsafe_code)]
use tl_core::{Hash, Result};
use tl_job::{Heartbeat, JobAssignment, JobEvent, Lease, WorkerId};

/// A handshake grant, never sent on each batch. Do not log bearer material.
pub struct PeerTicket {
    pub peer: WorkerId,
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

/// Bounded, independent send and receive capabilities allow cancellation
/// and progress while other work is pending. Reconnect requires a fresh ticket.
pub trait Dispatch: Send + Sync {
    fn assign(&self, job: JobAssignment) -> impl Future<Output = Result<()>> + Send;
    fn cancel(&self, lease: &Lease) -> impl Future<Output = Result<()>> + Send;
}

pub trait WorkerEvents: Send + Sync {
    fn heartbeat(&self, capabilities: Heartbeat) -> impl Future<Output = Result<()>> + Send;
    fn report(&self, event: JobEvent) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// One batch per frame. A carrier can pass a local handle or IPC bytes.
/// Sending, reading, and granting credit can proceed concurrently.
pub trait PeerStream: Send + Sync {
    type Frame: Send;
    fn carrier(&self) -> Carrier;
    fn grant(&self, additional: Credit) -> impl Future<Output = Result<()>> + Send;
    fn send(&self, frame: Self::Frame) -> impl Future<Output = Result<()>> + Send;
    fn receive(&self) -> impl Future<Output = Result<Option<Self::Frame>>> + Send;
}

pub trait Connect {
    type Stream: PeerStream;
    fn open(&self, ticket: PeerTicket, stream: &Hash) -> impl Future<Output = Result<Self::Stream>> + Send;
}
