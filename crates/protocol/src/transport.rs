//! FGP transports (design §6): direct call within a process, a shared-memory Arrow arena
//! with a Unix socket for handles on one machine (plain Unix socket when shared memory is
//! unavailable), TCP with TLS between machines. Each connection settles its transport at
//! `Hello`; messages and semantics are identical on all of them. QUIC and GPU-to-GPU
//! transports are not implemented.

#[allow(unsafe_code)]
mod arena;
mod buffers;
mod conn;
mod data;
#[allow(unsafe_code)]
mod liveness;
mod net;
mod peer;
pub mod shareable;
#[allow(unsafe_code)]
mod shm;
pub mod tls;

pub use buffers::body_bytes;
pub use conn::{Conn, Remote, TransportKind, direct_pair, supported};
pub use data::{
    batch_bytes, bytes_batch, data_peer, fetch_chunks, identity_from, node_peer, read_range, upload,
};

pub use net::{Address, Incoming, Listener, dial, dial_through};

pub use peer::{Peer, Replies};

pub use shm::shm_dir;
