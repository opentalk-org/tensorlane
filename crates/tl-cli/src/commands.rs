use std::{net::SocketAddr, path::PathBuf};
use tl_catalog::Query;
use tl_core::Hash;
use tl_run::{RunId, StoreId};

pub enum Target {
    File { path: String, names: Vec<String> },
    Preset(String),
}

pub struct Selection {
    pub target: Target,
    pub from_ref: Option<String>,
    /// One ordered --cache program. Binding to anonymous IDs belongs to tl-plan.
    pub cache: Option<String>,
}

pub enum Format {
    Table,
    Json,
    Csv,
    Ndjson,
}

pub enum PinCommand {
    List,
    Add { target: String, reference: Option<String> },
    Remove(String),
}

pub enum SecretCommand {
    SetFromStdin(String),
    List,
    Remove(String),
}

pub enum Role {
    Client,
    Node,
    Owner,
}

pub enum AuthCommand {
    Login { url: String, alias: Option<String> },
    Logout,
    CreateToken(Role),
    Share { audience: String, revoke: bool },
}

pub enum NodeCommand {
    Join { server: Option<String>, token_file: Option<PathBuf> },
    Scale { operation: String, count: u32 },
    Drain,
}

pub enum GcCommand {
    Collect { dry_run: bool, drop_target: Option<String> },
    ConfigGet(String),
    ConfigSet { key: String, value: String },
}

/// Parsed client intent only. Host paths, display choices and credentials
/// never enter the planner or job assignment.
pub enum Command {
    Init {
        directory: Option<PathBuf>,
    },
    Check {
        codegen: bool,
        update_lock: bool,
    },
    Fmt {
        files: Vec<String>,
        check: bool,
    },
    Lsp,
    Fetch {
        remote: StoreId,
        branch: Option<String>,
    },
    Pull {
        remote: StoreId,
        branch: Option<String>,
        slice: Option<Query>,
    },
    Push {
        remote: StoreId,
        source: Option<String>,
        destination: Option<String>,
    },
    Branch {
        delete: Option<String>,
    },
    Reset {
        reference: String,
    },
    Log {
        limit: Option<u32>,
    },
    Diff {
        left: String,
        right: String,
    },
    Pin(PinCommand),
    Gc(GcCommand),
    Plan(Selection),
    Run {
        selection: Selection,
        expected_plan_hash: Option<Hash>,
        message: Option<String>,
        follow: bool,
        detach: bool,
    },
    Retry {
        run: Option<RunId>,
        only_errors: bool,
        workers: Option<u32>,
        filter: Option<String>,
    },
    Cancel(RunId),
    Wait {
        run: Option<RunId>,
        timeout_ms: Option<u64>,
    },
    Status {
        run: Option<RunId>,
        watch: bool,
        errors: bool,
        group_by: Option<String>,
        workers: bool,
    },
    Sql(Query),
    Ui {
        listen: SocketAddr,
    },
    Doctor,
    Secret(SecretCommand),
    Auth(AuthCommand),
    Server {
        listen: SocketAddr,
        config: Option<PathBuf>,
    },
    Node(NodeCommand),
}

pub struct Invocation {
    pub store: Option<StoreId>,
    pub branch: Option<String>,
    pub format: Format,
    pub command: Command,
}
