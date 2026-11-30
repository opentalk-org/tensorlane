//! TCP+TLS carrier with stripes and keepalive (architecture §4). Owner: package A.

use crate::{Link, Listener, Stream};
use fg_model::Result;

/// TLS material of a TCP carrier; `stripes` connections (1..=64) carry one link.
#[derive(Clone, Debug)]
pub struct Tls {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub stripes: u8,
    pub remote: bool,
}

/// Who is on the other end of a link.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Peer {
    pub token: Option<String>,
    pub addr: String,
}

impl Link {
    pub async fn dial_tcp(_addr: &str, _tls: Tls) -> Result<Link> {
        todo!("A")
    }
    pub fn peer(&self) -> Peer {
        todo!("A")
    }
}

impl Listener {
    pub async fn bind_tcp(_addr: &str, _tls: Tls) -> Result<Listener> {
        todo!("A")
    }
}

impl Stream {
    /// Counts device ref `id` as held until the reader releases it or the stream closes.
    pub fn hold_device(&self, _id: u64) {
        todo!("A")
    }
    /// The device refs the reader released since the last call.
    pub async fn released(&self) -> Vec<u64> {
        todo!("A")
    }
}
