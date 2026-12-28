//! Typed command inputs, repository tools, client sessions and presentation.
#![doc = include_str!("../tests/boundaries.md")]
#![forbid(unsafe_code)]
use tl_api::RunState;
use tl_core::Result;
pub type BlockResult<T> = Result<T>;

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

/// The embedded worker consumes opaque grants. The CLI has no provider credentials.
pub type CopyPack =
    fn(Vec<u8>, Vec<u8>) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send>>;

mod args;
mod args_ext;
mod auth;
mod screen;
mod secret;
mod store;
pub use args::{Command, Invocation, SelectionArgs, exit};
pub use args_ext::{AppArgs, AppCommand, RunFlags, SchemaArgs, VisitorArgs, WatchArgs};
pub use auth::{Auth, NodeJoin, join};
pub use screen::{Announced, ScreenCommand, announce};
pub use secret::Secret;
pub use store::{Removal, Store, StoreArgs, run as run_store_command};

mod tools;
/// Run the local repository tools. A diagnostic failure returns status 1.
pub fn repository_tool(command: Command, json: bool, locked: bool) -> Result<u8> {
    tools::run(command, json, locked)
}

mod client;
pub use client::scratch::Scratch;
mod session;
pub use client::{
    AppLaunch, Discovered, RunOptions, discover, local_edit, local_plan, local_run, local_sql, neighbours,
    payload_profile, resolve_app_launch,
};
pub use session::{BlobUpload, Changefeed, Session, SqlRows, Subscription, attach_app, attach_workbench};

pub fn block_on<T>(task: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(tl_core::runtime)?
        .block_on(task)
}
