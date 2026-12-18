//! Typed command inputs, repository tools, client sessions and presentation.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_api::RunState;
use tl_core::Result;

/// A nonterminal snapshot has no exit code unless the caller timed out.
pub fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8> {
    match state {
        RunState::Succeeded(_) => Some(0),
        RunState::Failed | RunState::Cancelled => Some(1),
        RunState::Partial(_) => Some(3),
        RunState::Queued | RunState::Running => timed_out.then_some(2),
    }
}

pub use tl_api::{Selection, Target};

pub enum Format {
    Table,
    Json,
    Csv,
    Ndjson,
}

mod args;
pub use args::{Command, Invocation, exit};

mod tools;
/// Run the local repository tools. A diagnostic failure returns status 1.
pub fn repository_tool(command: Command, json: bool, locked: bool) -> Result<u8> {
    tools::run(command, json, locked)
}

mod client;
mod session;
pub use client::{RunOptions, local_edit, local_plan, local_run, local_sql};
pub use session::{Session, SqlRows, Subscription};
