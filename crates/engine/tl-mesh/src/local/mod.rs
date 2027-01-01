//! Carriers that never leave the host.
mod bounded;
mod channel;
#[cfg(any(test, not(target_os = "linux")))]
mod heap;
#[cfg(target_os = "linux")]
mod memfd;
#[cfg(target_os = "linux")]
mod packets;
#[cfg(any(test, not(target_os = "linux")))]
mod stream;
mod unix;

pub use bounded::Bounded;
pub use channel::{InProcessReceiver, InProcessSender, in_process};
#[cfg(not(target_os = "linux"))]
pub use heap::SealedMemfd;
#[cfg(target_os = "linux")]
pub use memfd::SealedMemfd;
pub use unix::UnixTransport;
