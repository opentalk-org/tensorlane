//! One command parser for both the public client and private host startup.
use crate::repository_tool;
use clap::{Parser, Subcommand};
use std::{io::Write, process::ExitCode};

#[derive(Parser)]
#[command(version, about = "Work with Tensorlane projects")]
pub struct Invocation {
    /// Local store path.
    #[arg(long, global = true)]
    store: Option<String>,
    /// Data branch.
    #[arg(long, global = true)]
    branch: Option<String>,
    /// Print machine-readable results.
    #[arg(long, global = true)]
    pub json: bool,
    /// Require current dependency pins during check or planning.
    #[arg(long, global = true)]
    locked: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    #[command(name = "__editor", hide = true)]
    Editor,
    #[command(name = "__host", hide = true)]
    Host { root: std::path::PathBuf },
    #[command(name = "__actor", hide = true)]
    Actor { name: String },
    #[command(hide = true)]
    Edit { address: String, action: String },
    /// Initialize a project in a Git checkout or an empty directory.
    Init { directory: Option<std::path::PathBuf> },
    /// Preview selected work against an immutable source snapshot.
    Plan {
        /// File, file.tlane:table or run preset.
        target: String,
        /// Optional table and column names after a file.
        names: Vec<String>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        cache: Option<String>,
    },
    /// Run selected targets against an immutable source snapshot.
    Run {
        target: String,
        names: Vec<String>,
        #[arg(short = 'm', long)]
        message: Option<String>,
        #[arg(long)]
        from: Option<String>,
        #[arg(long)]
        plan: Option<String>,
        #[arg(long)]
        cache: Option<String>,
        #[arg(long)]
        detach: bool,
    },
    /// Retry a failed run using its archived source and inputs.
    Retry {
        run_id: Option<String>,
        #[arg(long)]
        only_errors: bool,
        #[arg(long)]
        workers: Option<std::num::NonZeroU32>,
        #[arg(long)]
        filter: Option<String>,
    },
    /// Show run progress. The default is the latest run on the selected branch.
    Status {
        run_id: Option<String>,
        #[arg(short, long)]
        watch: bool,
        #[arg(long)]
        workers: bool,
        #[arg(long)]
        errors: bool,
    },
    /// Wait for a terminal state. Exit 2 if the deadline expires.
    Wait {
        run_id: Option<String>,
        #[arg(long, value_parser = crate::client::observation::duration, value_name="DURATION")]
        timeout: Option<u64>,
    },
    /// Stop the specified run before publication.
    Cancel { run_id: String },
    /// List data branches or delete an unprotected branch.
    Branch {
        #[arg(short = 'd', value_name = "NAME")]
        delete: Option<String>,
    },
    /// Move the selected data branch back to an available ancestor.
    Reset { reference: String },
    /// Follow the data branch history from its current head.
    Log {
        #[arg(short = 'n', default_value_t = 20)]
        limit: u32,
    },
    /// Stream a read-only SQL query.
    Sql {
        statement: String,
        #[arg(long)]
        params: Option<String>,
        #[arg(long, value_parser = ["table","ndjson","csv"],default_value = "table")]
        format: String,
    },
    /// Check all visible pipelines offline.
    Check {
        /// Regenerate the Python and Rust type files before checking.
        #[arg(long)]
        codegen: bool,
        /// Refresh pinned Git, uv, PEP 723 and Cargo dependencies.
        #[arg(long)]
        update_lock: bool,
        /// Fail when any enabled warning is reported.
        #[arg(long)]
        deny_warnings: bool,
        /// Suppress a warning by code. May be repeated.
        #[arg(long, value_delimiter = ',')]
        allow: Vec<String>,
    },
    /// Format visible .tlane files or report drift.
    Fmt {
        #[arg(long)]
        check: bool,
        files: Vec<String>,
    },
    /// Serve editor requests over stdio.
    Lsp,
}

impl Invocation {
    pub fn parse() -> Self {
        <Self as Parser>::parse()
    }

    pub fn execute(self) -> tl_core::Result<u8> {
        let Invocation { command, json, locked, store, branch } = self;
        match command {
            Command::Editor => crate::client::editor::serve(store, branch),
            Command::Actor { name } => crate::client::actor(store, branch, name, locked),
            Command::Edit { address, action } => crate::local_edit(store, branch, address, action, locked),
            Command::Host { .. } => Err(tl_core::invalid("private host requires launcher ownership")),
            Command::Plan { target, names, from, cache } => {
                crate::local_plan(store, branch, (target, names), from, cache, locked, json)
            }
            Command::Run { target, names, message, from, plan, cache, detach } => crate::local_run(
                (target, names),
                crate::RunOptions {
                    store,
                    branch,
                    from_ref: from,
                    cache,
                    expected: plan,
                    message,
                    detach,
                    locked,
                    json,
                },
            ),
            Command::Retry { run_id, only_errors, workers, filter } => {
                crate::client::observation::retry(store, branch, run_id, workers, only_errors, filter, json)
            }
            Command::Status { run_id, watch, workers, errors } => {
                let mode = if watch { tl_api::Observe::Watch } else { tl_api::Observe::Once };
                crate::client::observation::observe(store, branch, run_id, mode, workers, errors, json)
            }
            Command::Wait { run_id, timeout } => crate::client::observation::observe(
                store,
                branch,
                run_id,
                tl_api::Observe::Wait { timeout_ms: timeout },
                false,
                false,
                json,
            ),
            Command::Cancel { run_id } => crate::client::observation::cancel(store, branch, run_id, json),
            Command::Branch { delete: None } => crate::client::observation::branches(store, json),
            Command::Branch { delete: Some(name) } => crate::client::observation::change_branch(
                store,
                Some(name),
                tl_api::BranchChange::Delete,
                json,
            ),
            Command::Reset { reference } => crate::client::observation::change_branch(
                store,
                branch,
                tl_api::BranchChange::Reset(reference),
                json,
            ),
            Command::Log { limit } => crate::client::observation::log(store, branch, limit, json),
            Command::Sql { statement, params, format } => {
                let format = match format.as_str() {
                    _ if json => crate::Format::Json,
                    "ndjson" => crate::Format::Ndjson,
                    "csv" => crate::Format::Csv,
                    _ => crate::Format::Table,
                };
                crate::local_sql(store, branch, statement, params, format)
            }
            Command::Check { .. } | Command::Init { .. } | Command::Fmt { .. } | Command::Lsp => {
                repository_tool(command, json, locked)
            }
        }
    }
}

pub fn exit(result: tl_core::Result<u8>, json: bool) -> ExitCode {
    match result {
        Ok(code) => code.into(),
        Err(e) => {
            if json {
                let _ = writeln!(std::io::stdout().lock(), "{}", serde_json::json!({"error":e.to_string()}));
            } else {
                let _ = writeln!(std::io::stderr().lock(), "error: {e}");
            }
            ExitCode::FAILURE
        }
    }
}
