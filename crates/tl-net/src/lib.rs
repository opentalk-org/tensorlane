//! Peer transport at process boundaries.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_core::{Hash, Result};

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

pub trait Connect<Peer> {
    type Stream: PeerStream;
    fn open(
        &self,
        ticket: PeerTicket<Peer>,
        stream: &Hash,
    ) -> impl Future<Output = Result<Self::Stream>> + Send;
}
