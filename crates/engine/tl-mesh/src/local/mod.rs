//! Carriers that never leave the host.
mod channel;
mod memfd;
mod unix;

pub use channel::{InProcessReceiver, InProcessSender, in_process};
pub use memfd::{Bounded, SealedMemfd};
pub use unix::UnixTransport;
