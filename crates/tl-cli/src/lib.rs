//! Typed command inputs, launcher boundaries and presentation. No executable is installed yet.
#![forbid(unsafe_code)]
mod catalog;
mod commands;
mod worker;

pub use catalog::{collect, query};
pub use commands::{
    AuthCommand, Command, Format, GcCommand, Invocation, NodeCommand, PinCommand, Role, SecretCommand,
    Selection, Target,
};
pub use worker::execute_compute;

use tl_catalog::Catalog;
use tl_coord::{Coordinator, Dispatch, RunState};
use tl_core::{Map, Result};
use tl_graph::{DesiredGraph, Schema, SourceMap};
use tl_lang::{Frontend, SqlLogicalValidator};
use tl_node::{ComputeHost, WorkerEvents};
use tl_run::StoreId;
use tl_server::CompilerHook;
use tl_source::Vfs;
use tl_sql::Logical;

/// Local and hosted projects bind the same schema-only SQL capability.
/// Only the assembly layer depends on both the compiler and SQL provider.
pub fn project<C: Catalog, D: Dispatch>(
    store: StoreId,
    catalog: C,
    workers: D,
    sql: impl Logical,
) -> (Coordinator<C, D>, impl CompilerHook) {
    let compiler = Frontend::new(ViewTypes(sql));
    let owner = Coordinator::new(store, catalog, workers);
    (owner, ProjectCompiler(compiler))
}

/// Bind the progress path before advertising either a local or a joined node.
/// The returned host is itself a dispatch endpoint.
pub async fn node<N: ComputeHost + Dispatch>(
    mut host: N,
    events: impl WorkerEvents + Clone + 'static,
) -> Result<N> {
    host.bind(events.clone())?;
    events.heartbeat(host.capabilities()).await?;
    Ok(host)
}

struct ViewTypes<L>(L);
impl<L: Logical> SqlLogicalValidator for ViewTypes<L> {
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
        self.0.validate_view(query, inputs)
    }
}

struct ProjectCompiler<L>(Frontend<ViewTypes<L>>);
impl<L: Logical> CompilerHook for ProjectCompiler<L> {
    fn compile(&mut self, snapshot: &dyn Vfs) -> Result<(DesiredGraph, SourceMap)> {
        self.0.compile(snapshot)
    }
}

/// A nonterminal snapshot has no exit code unless the caller timed out.
pub fn wait_exit(state: &RunState, timed_out: bool) -> Option<u8> {
    match state {
        RunState::Succeeded(_) => Some(0),
        RunState::Failed | RunState::Cancelled => Some(1),
        RunState::Partial(_) => Some(3),
        RunState::Queued | RunState::Running => timed_out.then_some(2),
    }
}
