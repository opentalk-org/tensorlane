//! FGP transports (design §6): an in-process link of `Frame` values (test mode), a
//! shared-memory Arrow arena with a Unix socket for handles on one machine (plain Unix socket
//! when shared memory is unavailable), TCP with TLS between machines. Each connection settles
//! its transport at `Hello`; messages and semantics are identical on all of them.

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
pub use conn::{Conn, Remote, Rx, TransportKind, Tx, in_process_pair, supported};
pub use data::{
    DataConn, Upload, UploadChunk, UploadFile, data_peer, fetch_chunks, fetch_to, identity_from,
    node_peer,
};
pub use net::{Address, Incoming, Listener, client_hello, dial, dial_through, raise_nofile};
pub use peer::{Lane, Peer, Replies, Sessions};
pub use shm::{SHM_MIN_BYTES, shm_dir};

pub(crate) use liveness::DEAD_PEER;
