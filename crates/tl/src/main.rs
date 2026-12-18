//! Tensorlane launcher and private detached host entry point.
#![forbid(unsafe_code)]
use clap::{Parser, Subcommand};
use std::{io::Write, process::ExitCode};
use tl_cli::{Command, repository_tool};

#[derive(Parser)]
#[command(version, about = "Work with Tensorlane projects")]
struct Options {
    /// Local store path.
    #[arg(long, global = true)]
    store: Option<String>,
    /// Data branch.
    #[arg(long, global = true)]
    branch: Option<String>,
    /// Print machine-readable results.
    #[arg(long, global = true)]
    json: bool,
    /// Require current dependency pins during check or planning.
    #[arg(long, global = true)]
    locked: bool,
    #[command(subcommand)]
    tool: Tool,
}

#[derive(Subcommand)]
enum Tool {
    #[command(name = "__host", hide = true)]
    Host { root: std::path::PathBuf },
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

fn main() -> ExitCode {
    let Options { tool, json, locked, store, branch } = Options::parse();
    let result = match tool {
        Tool::Init { directory } => repository_tool(Command::Init { directory }, json),
        Tool::Host { root } => tl_server::serve_local(&root).map(|()| 0),
        Tool::Plan { target, names, from, cache } => {
            tl_cli::local_plan(store, branch, (target, names), from, cache, locked, json)
        }
        Tool::Sql { statement, params, format } => {
            let format = match format.as_str() {
                _ if json => tl_cli::Format::Json,
                "ndjson" => tl_cli::Format::Ndjson,
                "csv" => tl_cli::Format::Csv,
                _ => tl_cli::Format::Table,
            };
            tl_cli::local_sql(store, branch, statement, params, format)
        }
        Tool::Check { codegen, update_lock, deny_warnings, allow } => {
            repository_tool(Command::Check { codegen, update_lock, locked, deny_warnings, allow }, json)
        }
        Tool::Fmt { files, check } => repository_tool(Command::Fmt { files, check }, json),
        Tool::Lsp => repository_tool(Command::Lsp, json),
    };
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
