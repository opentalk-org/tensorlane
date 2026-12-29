//! Everything that TCP, QUIC and relayed connections share runs once, over `(SendStream, RecvStream)`.
mod channel;
mod connection;
mod frame;
mod link;
mod listener;
mod relay;
mod stream;
#[cfg(test)]
mod tests;
mod tls;

pub(crate) use channel::{Receiver, Sender, largest};
pub(crate) use connection::{Connection, dial_reverse, quic_endpoint};
pub(crate) use frame::{read_control, send_control};
pub(crate) use link::{Links, Opened};
pub(crate) use listener::{Route, Streams, drain, listen, refuse, serve};
pub(crate) use stream::{Broken, Reader, SendStream, Wire, lost};
pub(crate) use tls::Tls;

pub use link::RelayAddr;
pub use listener::PeerListener;
pub use relay::Relay;
pub use tls::PeerIdentity;
