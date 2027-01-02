//! The command line.
use std::{
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    path::PathBuf,
    time::Duration,
};

use clap::{Parser, Subcommand, ValueEnum};
use tl_api::CollectionMode;

use crate::{
    auth::{Auth, Token},
    commands::{ProjectCommand, Secret, Store},
    output::{Detail, Format},
    screen::ScreenCommand,
};

mod flags;
mod hidden;
#[cfg(test)]
mod tests;

pub(crate) use flags::{
    AppCommand, CodeArgs, EditKind, FetchArgs, GatewayArgs, MigrateArgs, RunFlags, SchemaArgs, SelectionArgs,
    ShareArgs, VisitorArgs, WatchArgs, WatchFormat,
};
use flags::{collection_mode, duration};
pub(crate) use hidden::Hidden;

#[derive(Parser)]
#[command(version, about = "Work with Tensorlane projects")]
pub struct Invocation {
    /// Local store path, hosted alias:project or bucket:<name> of a [bucket.<name>] in the settings.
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
    pub locked: bool,
    #[command(subcommand)]
    pub(crate) command: Command,
}

/// The files of a new project.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Template {
    /// A table and a Python function that runs on it.
    Default,
    /// Only a table, which needs no Python.
    Minimal,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Print where the project answers HTTP, as JSON. The SDKs run this to
    /// connect to a folder or a saved login; it may print that login's token.
    Api,
    /// Check this machine and, in a project or with --store, its store, workers, disk and payload access.
    Doctor {
        /// Also write a tiny object to the store and delete it again.
        #[arg(long)]
        write_test: bool,
    },
    /// Initialize a project in a Git checkout or an empty directory.
    Init {
        directory: Option<PathBuf>,
        /// What a new project starts with.
        #[arg(long, value_enum, default_value = "default")]
        template: Template,
    },
    /// Preview selected work against an immutable source snapshot.
    Plan(SelectionArgs),
    /// Run selected targets against an immutable source snapshot.
    Run {
        #[command(flatten)]
        selection: SelectionArgs,
        #[command(flatten)]
        flags: RunFlags,
    },
    /// Retry a failed run using its archived source and inputs.
    Retry {
        /// The latest failed run by default.
        run_id: Option<String>,
        /// Only the rows that failed.
        #[arg(long)]
        only_errors: bool,
        /// How many workers may take part.
        #[arg(long)]
        workers: Option<NonZeroU32>,
        /// Only failures that this SQL condition holds for.
        #[arg(long)]
        filter: Option<String>,
    },
    /// Show run progress. The default is the latest run on the selected branch.
    #[command(visible_alias = "observe")]
    Status {
        run_id: Option<String>,
        #[arg(short, long)]
        watch: bool,
        #[command(flatten)]
        detail: Detail,
    },
    /// Wait for a terminal state. Exit 2 if the deadline expires.
    Wait {
        run_id: Option<String>,
        #[arg(long, value_parser = duration, value_name="DURATION")]
        timeout: Option<Duration>,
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
    /// List tags, name the result of a run, or remove a name with -d.
    Tag {
        name: Option<String>,
        /// The run to name, the latest one by default.
        #[arg(long, value_name = "ID", requires = "name")]
        run: Option<String>,
        #[arg(short = 'd', value_name = "NAME", conflicts_with = "name")]
        delete: Option<String>,
    },
    /// Track a branch of another store without copying its data.
    Fetch(FetchArgs),
    /// Copy a branch, or one SQL slice of it, for reads without the other store.
    Pull {
        #[command(flatten)]
        from: FetchArgs,
        /// Only the rows of this query over one table.
        #[arg(long, value_name = "QUERY")]
        slice: Option<String>,
    },
    /// Publish a branch, or only some of its tables, to another store.
    Push {
        /// The selected branch by default, also if this is a table or a file.
        source: Option<String>,
        /// Only these tables, each `file.tlane:table` or all of a `file.tlane`.
        #[arg(conflicts_with = "slice")]
        targets: Vec<String>,
        /// alias:project of a saved login, bucket:<name> of the settings, or the address of a store.
        #[arg(long)]
        to: String,
        /// Only the rows of this query over one table.
        #[arg(long, value_name = "QUERY")]
        slice: Option<String>,
    },
    /// Materialize a read-only view of a table for others, or revoke one with `share revoke ID`.
    Share(ShareArgs),
    /// Stop a share. Copies that somebody made of it stay.
    RevokeShare { id: String },
    /// Preview or reclaim stored data that nothing refers to.
    Gc {
        #[arg(long)]
        dry_run: bool,
        /// Give up this table or column, although a branch has it.
        #[arg(long)]
        drop: Option<String>,
        /// Only what nothing uses (manual), also history that the policy gives up (auto), also mostly unused packs
        /// (compact), or all of that (full).
        #[arg(long, default_value = "manual", value_parser = collection_mode, conflicts_with_all=["config", "drop"],
            value_name = "manual|auto|compact|full")]
        mode: CollectionMode,
        /// Read the policy, or set it from one JSON document.
        #[arg(long, num_args=1..=2, conflicts_with_all=["drop", "dry_run"], value_name="get|set JSON")]
        config: Vec<String>,
    },
    /// Keep branches and tags in PostgreSQL or in object storage. Payloads stay where they are.
    MigrateRefs(MigrateArgs),
    /// Protect a table or commit, list pins with `pin ls` or release one with `pin rm ID`.
    Pin {
        target: String,
        id: Option<String>,
        #[arg(long = "ref")]
        reference: Option<String>,
    },
    /// Release a pin.
    Unpin { id: String },
    /// Serve the Workbench over unauthenticated HTTP while this session remains open, or see and control its open tabs.
    #[command(args_conflicts_with_subcommands = true)]
    Ui {
        #[command(subcommand)]
        action: Option<ScreenCommand>,
        /// Whoever can reach this address may do what --open says, without a token.
        #[arg(long, default_value = "127.0.0.1")]
        host: IpAddr,
        #[arg(long, default_value_t = 7749)]
        port: u16,
        /// Serve every project below this directory in one window.
        #[arg(long, value_name = "DIR")]
        scan: Option<PathBuf>,
        /// Open an HTML view as a full page.
        #[arg(long, value_name = "PATH", conflicts_with = "scan")]
        view: Option<PathBuf>,
        #[command(flatten)]
        visitors: VisitorArgs,
    },
    /// Serve configured projects on an authenticated listener.
    Server {
        /// The configuration, `server.toml` unless named.
        #[arg(long, conflicts_with = "root")]
        config: Option<PathBuf>,
        /// Serve the projects below this directory of this machine, without a configuration.
        #[arg(long, value_name = "DIR")]
        root: Option<PathBuf>,
        #[arg(long)]
        listen: Option<SocketAddr>,
    },
    /// List and make projects on a server.
    #[command(subcommand)]
    Project(ProjectCommand),
    /// Join a server as a worker using a token file or stdin.
    #[command(visible_alias = "worker")]
    Node {
        #[arg(long, default_value = "-")]
        join_token_file: PathBuf,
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
    Auth(Auth),
    /// Tokens of the selected project, as in `auth token`.
    #[command(subcommand)]
    Token(Token),
    /// Manage encrypted secrets. Set reads a value from stdin.
    #[command(subcommand)]
    Secret(Secret),
    /// Remove this project's Tensorlane data, or move its refs.
    #[command(subcommand)]
    Store(Store),
    /// Follow the data branch history from its current head.
    Log {
        #[arg(short = 'n', default_value_t = 20)]
        limit: u32,
    },
    /// List, print or extract the archived code of a version, without any checkout.
    Code(CodeArgs),
    /// Stream a read-only SQL query.
    Sql {
        statement: String,
        /// A JSON list for `?`, or an object for names.
        #[arg(long)]
        params: Option<String>,
        #[arg(long, value_enum, default_value = "table")]
        format: Format,
    },
    /// Change rows of an external table. JSON rows come from standard input, one per line or as a list.
    Edit {
        /// file.tlane:table
        table: String,
        #[arg(value_enum)]
        action: EditKind,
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
    Schema(SchemaArgs),
    /// Stream cursor-based changefeed deltas for a table.
    Watch(WatchArgs),
    /// List or launch declared `[app.*]` services.
    #[command(subcommand)]
    App(AppCommand),
    #[command(flatten)]
    Hidden(Hidden),
}

impl Invocation {
    /// Read the command line of this process. A wrong one ends the process with its usage.
    pub fn parse() -> Self {
        <Self as Parser>::parse()
    }
}
