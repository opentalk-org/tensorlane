//! One command parser for both the public client and private host startup.
use crate::{client::observation::maintenance, repository_tool};
use clap::{Parser, Subcommand};
use std::{io::Write, process::ExitCode};
use tl_api::Maintenance;

#[derive(Parser)]
#[command(version, about = "Work with Tensorlane projects")]
pub struct Invocation {
    /// Local store path or hosted alias:project.
    #[arg(long, global = true)]
    pub store: Option<String>,
    /// Data branch.
    #[arg(long, global = true)]
    pub branch: Option<String>,
    /// Print machine-readable results.
    #[arg(long, global = true)]
    pub json: bool,
    /// Require current dependency pins during check or planning.
    #[arg(long, global = true)]
    locked: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(clap::Args)]
pub struct SelectionArgs {
    /// File, file.tlane:table or run preset.
    pub target: String,
    /// Optional table and column names after a file.
    pub names: Vec<String>,
    #[arg(long)]
    pub from: Option<String>,
    #[arg(long)]
    pub cache: Option<String>,
}

#[derive(Subcommand)]
pub enum Command {
    #[command(name = "__editor", hide = true)]
    Editor,
    #[command(name = "__tag", hide = true)]
    Tag { name: String, commit: String, run: String },
    #[command(name = "__untag", hide = true)]
    Untag { name: String, commit: String, version: String },
    #[command(name = "__scratch", hide = true)]
    Scratch {
        target: String,
        #[arg(long)]
        from: Option<String>,
    },
    #[command(name = "__host", hide = true)]
    Host { root: std::path::PathBuf },
    #[command(name = "__actor", hide = true)]
    Actor { name: String },
    #[command(hide = true)]
    Edit { address: String, action: String },
    /// Print where the project answers HTTP, as JSON. The SDKs run this to
    /// connect to a folder or a saved login; it may print that login's token.
    Api,
    /// Check the local catalog, Git run, disk and scoped payload access.
    /// R2 uses one read-only list request. No test object is written.
    Doctor,
    /// Initialize a project in a Git checkout or an empty directory.
    Init { directory: Option<std::path::PathBuf> },
    /// Preview selected work against an immutable source snapshot.
    Plan(SelectionArgs),
    /// Run selected targets against an immutable source snapshot.
    Run {
        #[command(flatten)]
        selection: SelectionArgs,
        #[command(flatten)]
        flags: crate::args_ext::RunFlags,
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
        #[command(flatten)]
        detail: crate::client::observation::Detail,
    },
    /// Wait for a terminal state. Exit 2 if the deadline expires.
    Wait {
        run_id: Option<String>,
        #[arg(long, value_parser = crate::client::observation::duration, value_name="DURATION")]
        timeout: Option<u64>,
    },
    /// Stop the specified run before publication.
    Cancel { run_id: String },
    /// List data branches, delete an unprotected branch or fast-forward one.
    Branch {
        #[arg(short = 'd', value_name = "NAME", conflicts_with_all = ["name", "fast_forward"])]
        delete: Option<String>,
        /// The branch to fast-forward.
        #[arg(requires = "fast_forward")]
        name: Option<String>,
        /// Move NAME to this descendant data branch or commit of its head.
        #[arg(long, value_name = "REF", requires = "name")]
        fast_forward: Option<String>,
    },
    /// Move the selected data branch back to an available ancestor.
    Reset { reference: String },
    /// Compare source and output changes between two revisions.
    Diff { range: String },
    /// Track a remote branch and its Git revision without downloading table data.
    Fetch {
        remote: String,
        #[arg(default_value = "main")]
        source: String,
    },
    /// Materialize remote tables or a single-table SQL slice for offline reads.
    Pull {
        remote: String,
        #[arg(default_value = "main")]
        source: String,
        #[arg(long)]
        slice: Option<String>,
    },
    /// Publish a branch to another project or promote a tracked branch.
    Push {
        source: Option<String>,
        #[arg(long)]
        to: String,
    },
    /// Preview or reclaim unprotected stored outputs.
    Gc {
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        drop: Option<String>,
        /// Read the policy, or set it from one JSON document.
        #[arg(long, num_args=1..=2, conflicts_with_all=["drop", "dry_run"], value_name="get|set JSON")]
        config: Vec<String>,
    },
    /// Protect a path or commit, list pins with ls or release one with rm.
    Pin {
        target: String,
        id: Option<String>,
        #[arg(long = "ref")]
        reference: Option<String>,
    },
    /// Serve the Workbench over unauthenticated HTTP while this session remains open, or see and control its open tabs.
    #[command(args_conflicts_with_subcommands = true)]
    Ui {
        #[command(subcommand)]
        action: Option<crate::ScreenCommand>,
        /// Whoever can reach this address may do what --open says, without a token.
        #[arg(long, default_value = "127.0.0.1")]
        host: std::net::IpAddr,
        #[arg(long, default_value_t = 7749)]
        port: u16,
        /// Serve every project below this directory in one window.
        #[arg(long, value_name = "DIR")]
        scan: Option<std::path::PathBuf>,
        /// Open an HTML view as a full page.
        #[arg(long, value_name = "PATH", conflicts_with = "scan")]
        view: Option<std::path::PathBuf>,
        #[command(flatten)]
        visitors: crate::args_ext::VisitorArgs,
    },
    /// Serve configured projects on an authenticated listener.
    Server {
        #[arg(long, default_value = "server.toml")]
        config: std::path::PathBuf,
        #[arg(long)]
        listen: Option<std::net::SocketAddr>,
    },
    /// Join a server as a worker using a token file or stdin.
    Node {
        #[arg(long, default_value = "-")]
        join_token_file: std::path::PathBuf,
        #[arg(long)]
        server: Option<String>,
        /// Change the active worker limit on a running node.
        #[arg(long, conflicts_with_all=["server","join_token_file","drain"])]
        scale: Option<String>,
        /// Stop admitting work and finish active assignments.
        #[arg(long, conflicts_with_all=["server","join_token_file"])]
        drain: bool,
    },
    /// Manage hosted credentials.
    Auth(crate::auth::Auth),
    /// Manage encrypted secrets. Set reads a value from stdin.
    #[command(subcommand)]
    Secret(crate::secret::Secret),
    /// Remove this project's Tensorlane data (`rm`); Git and sources stay.
    Store(crate::store::StoreArgs),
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
    /// Inspect declared tables, media columns, actors and apps.
    Schema(crate::args_ext::SchemaArgs),
    /// Stream cursor-based changefeed deltas for a table.
    Watch(crate::args_ext::WatchArgs),
    /// List or launch declared `[app.*]` services.
    App(crate::args_ext::AppArgs),
}

impl Invocation {
    pub fn parse() -> Self {
        <Self as Parser>::parse()
    }

    pub fn scratch(&self) -> tl_core::Result<crate::Scratch> {
        let Command::Scratch { target, from } = &self.command else {
            return Err(tl_core::invalid("expected scratch request"));
        };
        crate::client::scratch::stage(self.store.clone(), self.branch.clone(), target, from.as_deref())
    }

    pub fn execute<U: Future<Output = tl_core::Result<Vec<(String, String)>>>>(
        self,
        put: impl Fn(Vec<u8>, Vec<u8>) -> U,
        copy: crate::CopyPack,
    ) -> tl_core::Result<u8> {
        let Invocation { command, json, locked, store, branch } = self;
        match command {
            Command::Api => crate::client::api(store, branch),
            Command::Doctor => crate::client::doctor(store, branch, json),
            Command::Editor => crate::client::editor::serve(store, branch),
            Command::Tag { name, commit, run } => {
                crate::client::tag(store, branch, name, commit, tl_api::TagChange::Create { run }, json)
            }
            Command::Untag { name, commit, version } => {
                crate::client::tag(store, branch, name, commit, tl_api::TagChange::Remove { version }, json)
            }
            Command::Actor { name } => crate::client::actor(store, branch, name, locked),
            Command::Edit { address, action } => {
                crate::local_edit(store, branch, address, action, locked, put)
            }
            Command::Secret(_)
            | Command::Server { .. }
            | Command::Node { .. }
            | Command::Host { .. }
            | Command::Scratch { .. }
            | Command::Store(_) => Err(tl_core::invalid("service requires launcher ownership")),
            Command::Plan(args) => crate::local_plan(store, branch, args, locked, json),
            Command::Run { selection, flags } => {
                crate::args_ext::execute_run(store, branch, selection, flags, locked, json)
            }
            Command::Retry { run_id, only_errors, workers, filter } => {
                crate::client::observation::retry(store, branch, run_id, workers, only_errors, filter, json)
            }
            Command::Status { run_id, watch, detail } => {
                let mode = if watch { tl_api::Observe::Watch } else { tl_api::Observe::Once };
                crate::client::observation::observe(store, branch, run_id, mode, detail, json)
            }
            Command::Wait { run_id, timeout } => crate::client::observation::observe(
                store,
                branch,
                run_id,
                tl_api::Observe::Wait { timeout_ms: timeout },
                Default::default(),
                json,
            ),
            Command::Cancel { run_id } => crate::client::observation::cancel(store, branch, run_id, json),
            Command::Branch { delete: None, fast_forward: None, .. } => {
                crate::client::observation::branches(store, json)
            }
            // Clap pairs NAME with --fast-forward and keeps both apart from -d.
            Command::Branch { delete, name, fast_forward } => {
                let change =
                    fast_forward.map_or(tl_api::BranchChange::Delete, tl_api::BranchChange::FastForward);
                crate::client::observation::change_branch(store, delete.or(name), change, json)
            }
            Command::Reset { reference } => crate::client::observation::change_branch(
                store,
                branch,
                tl_api::BranchChange::Reset(reference),
                json,
            ),
            Command::Auth(options) => options.run(json, store),
            Command::Ui { action: Some(action), .. } => crate::screen::run(action, branch.as_deref(), json),
            // The launcher assembles owners for a scan; see `tl` main.
            Command::Ui { scan: Some(_), .. } => {
                Err(tl_core::invalid("tl ui --scan requires the tl launcher"))
            }
            Command::Ui { action: None, host, port, scan: None, view, visitors } => {
                crate::client::boundary::ui(store, branch, (host, port).into(), view, visitors.into(), json)
            }
            Command::Push { source, to } => {
                crate::client::observation::push(store, branch, source, to, json, copy)
            }
            Command::Pull { remote, source, slice } => {
                crate::client::local(store, branch, |session, _| async move {
                    let commit = session.pull(remote, source, slice).await?;
                    crate::client::observation::receipt(&commit, json)
                })
            }
            Command::Fetch { remote, source } => {
                crate::client::local(store, branch, |session, _| async move {
                    let origin = session.fetch(remote, source).await?;
                    crate::tools::emit(|out| {
                        if json {
                            writeln!(out, "{}", serde_json::json!(origin))
                        } else {
                            writeln!(out, "{}  {}", origin.branch, origin.commit)
                        }
                    })?;
                    Ok(0)
                })
            }
            Command::Gc { dry_run, drop, config } => {
                let policy = match config.as_slice() {
                    [] => None,
                    [get] if get == "get" => Some(None),
                    [set, value] if set == "set" => Some(Some(value.clone())),
                    _ => return Err(tl_core::invalid("expected --config get or --config set <JSON>")),
                };
                maintenance(store, branch, json, |branch| match policy {
                    Some(value) => Maintenance::Policy(value),
                    None => Maintenance::Gc(tl_api::Gc { dry_run, drop, branch, ..Default::default() }),
                })
            }
            Command::Diff { range } => maintenance(store, branch, json, |_| Maintenance::Diff { range }),
            Command::Pin { target, id, reference } => {
                crate::client::observation::pin(store, branch, json, target, id, reference)
            }
            Command::Log { limit } => crate::client::observation::log(store, branch, limit, json),
            Command::Sql { statement, params, format } => {
                crate::args_ext::execute_sql(store, branch, statement, params, format, json)
            }
            Command::Check { .. } | Command::Init { .. } | Command::Fmt { .. } | Command::Lsp => {
                repository_tool(command, json, locked)
            }
            Command::Schema(args) => crate::client::boundary::schema(store, branch, args.commit, json),
            Command::Watch(args) => {
                crate::client::boundary::watch(store, branch, args.target, args.since, args.format, json)
            }
            Command::App(args) => crate::client::boundary::app(store, branch, args.action, json),
        }
    }
}

pub(crate) fn diagnostic(error: &tl_core::Error) -> serde_json::Value {
    serde_json::json!({"error":error.to_string(),"code":error.code()})
}

pub fn exit(result: tl_core::Result<u8>, json: bool) -> ExitCode {
    match result {
        Ok(code) => code.into(),
        Err(e) => {
            if json {
                let _ = writeln!(std::io::stdout().lock(), "{}", diagnostic(&e));
            } else {
                let _ = writeln!(std::io::stderr().lock(), "error: {e}");
            }
            ExitCode::FAILURE
        }
    }
}
