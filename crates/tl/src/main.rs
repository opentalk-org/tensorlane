//! Assemble the local host and the client without linking a second command parser.
#![forbid(unsafe_code)]
use tl_cli::{Command, Invocation};

fn main() -> std::process::ExitCode {
    let invocation = Invocation::parse();
    let json = invocation.json;
    let result = match invocation.command {
        Command::Host { root } => {
            tl_server::serve_local(&root, tl_node::launch, tl_node::build, tl_node::start_actor, || {
                Ok(std::sync::Arc::new(tl_node::query_worker(256 << 20, 2)?))
            })
            .map(|()| 0)
        }
        _ => invocation.execute(),
    };
    tl_cli::exit(result, json)
}
