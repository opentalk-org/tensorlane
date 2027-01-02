//! The command line of Tensorlane: its arguments, what it prints, and the two ways to a project. A local one is
//! an engine in this process, which `tl` opens through [`LocalHost`]. A remote one is `tl-server` over HTTP.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]

mod archive;
mod args;
mod auth;
mod commands;
mod discover;
mod dispatch;
mod extract;
mod files;
mod host;
mod hosted;
mod output;
mod place;
mod screen;
mod settings;
mod source;
mod tools;

pub use archive::CheckoutArchive;
pub use args::Invocation;
pub use auth::{Endpoint, credential};
pub use discover::{Discovered, discover, neighbours};
pub use dispatch::exit;
pub use host::{LocalHost, LocalProject, Opened, ServerSetup, Service};
pub use screen::{Announced, announce};
pub use settings::bucket_profile;
/// What `tl fmt` makes of a file, for editors behind a server.
pub use tl_syntax::format as format_source;

use tl_api::RunState;

/// A nonterminal snapshot has no exit code unless the caller timed out.
pub fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8> {
    match state {
        RunState::Succeeded(_) => Some(0),
        RunState::Failed | RunState::Cancelled => Some(1),
        RunState::Partial(_) => Some(3),
        RunState::Queued | RunState::Running => timed_out.then_some(2),
    }
}
