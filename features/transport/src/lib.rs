//! FGP transports (design §6): direct call within a process, a shared-memory Arrow arena
//! with a Unix socket for handles on one machine (plain Unix socket when shared memory is
//! unavailable), TCP with TLS between machines. Each connection settles its transport at
//! `Hello`; messages and semantics are identical on all of them. QUIC and GPU-to-GPU
//! transports are not implemented.

#[allow(unsafe_code)]
mod arena;
pub mod buffers;
mod conn;
#[allow(unsafe_code)]
mod liveness;
mod net;
mod peer;
pub mod shareable;
#[allow(unsafe_code)]
mod shm;
pub mod tls;

pub use buffers::body_bytes;
pub use conn::{Conn, Remote, Rx, TransportKind, Tx, direct_pair, supported};
pub use net::{Address, Listener, dial};
pub use peer::{Peer, Replies, Tap};
pub use shm::{SHM_MIN_BYTES, shm_dir};
