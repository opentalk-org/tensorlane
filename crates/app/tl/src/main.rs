//! `tl`: the command line, the server and the worker in one binary. Everything else lives in the libraries. This
//! only decides which store, worker and key belong together.
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

mod actor;
mod build;
mod executor;
mod extension;
mod host;
mod keys;
mod paths;
mod project;
mod serve;
mod source;
mod store;

use std::process::ExitCode;
use std::sync::Arc;

/// The compiler recurses over nested expressions.
const STACK: usize = 64 << 20;

fn run() -> ExitCode {
    if let Some(asked) = serve::owner::requested() {
        return serve::owner::run(&asked);
    }
    let invocation = tl_cli::Invocation::parse();
    let json = invocation.json;
    tl_cli::exit(invocation.execute(Arc::new(host::Host)), json)
}

fn main() -> ExitCode {
    std::thread::Builder::new()
        .name("tl-main".into())
        .stack_size(STACK)
        .spawn(run)
        .expect("spawn the main command thread")
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}
