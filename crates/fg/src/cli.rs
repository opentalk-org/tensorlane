//! The client commands (docs/contract/cli.md): `Cmd`, one variant per command, its doc comment
//! the help. A parsed command becomes one `Rpc`; the reply prints as JSON or text.

pub(crate) use crate::cli_fmt::{Format, print, rows};
use clap::Subcommand;
use fg_model::ids::JobId;
use fg_model::rpc::{Rpc, StoreOptions, TokenKind};
use fg_model::{Error, Result};

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Cmd {
    /// Run a SQL query against tables and fg.* system tables (optionally scoped by a .trun/.tlane file)
    Sql {
        /// SQL query string, or a .trun/.tlane file when followed by a query
        query: String,
        /// SQL query string when the first argument is a .trun/.tlane file
        sql: Option<String>,
    },
    /// Show a .tlane/.trun project's sync status or a job's state
    Status {
        /// Job ID or path to .tlane/.trun file
        job: String,
    },
    /// Manage tables and rows (append, upsert, delete, mv, trace)
    #[command(subcommand)]
    Table(Table),
    /// Manage and inspect jobs (wait, cancel, retry, tag, errors, graph)
    #[command(subcommand)]
    Job(Job),
    /// Manage coordinator, nodes, and cluster health
    #[command(subcommand)]
    Cluster(Cluster),
    /// Manage worker pools and manual workers
    #[command(subcommand)]
    Worker(Worker),
    /// Configure storage backends and garbage collection
    #[command(subcommand)]
    Store(Store),
    /// Manage encrypted secrets (set, rm)
    #[command(subcommand)]
    Secret(Secret),
    /// Manage auth tokens (create, revoke)
    #[command(subcommand)]
    Token(Token),
    /// Manage projects and table sharing
    #[command(subcommand)]
    Project(Project),
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Table {
    /// Rename a table in the catalog (instant metadata-only move)
    #[command(visible_alias = "rename")]
    Mv {
        /// Existing table name
        old: String,
        /// New table name
        new: String,
    },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Job {
    /// Wait for a job to finish
    Wait {
        /// Job ID
        job: String,
        /// Timeout in seconds
        #[arg(long)]
        timeout: Option<f64>,
    },
    /// Cancel a running job
    Cancel {
        /// Job ID
        job: String,
    },
    /// Retry a job's failed rows
    Retry {
        /// Job ID to retry
        job: String,
        /// Retry only rows that errored
        #[arg(long)]
        only_errors: bool,
        /// Override worker count
        #[arg(long)]
        workers: Option<u32>,
        /// SQL filter predicate on rows to retry
        #[arg(long)]
        filter: Option<String>,
    },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Token {
    /// Create a token
    Create {
        #[arg(long)]
        org: Option<String>,
        #[arg(long, conflicts_with = "owner")]
        node: bool,
        #[arg(long)]
        owner: bool,
        #[arg(long, value_delimiter = ',')]
        hosts: Vec<String>,
        #[arg(long)]
        policy: Option<String>,
    },
    /// Revoke a token
    Revoke { id: String },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Secret {
    /// Set a secret
    Set { name: String },
    /// Remove a secret
    Rm { name: String },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Store {
    /// Set a store
    Set {
        target: String,
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        region: Option<String>,
        #[arg(long, id = "access-key")]
        access_key: Option<String>,
        #[arg(long)]
        secret_key_stdin: bool,
        #[arg(long)]
        allow_http: bool,
        #[arg(long)]
        default: bool,
    },
    /// List stores
    Ls {
        #[arg(long)]
        org: Option<String>,
    },
    /// Unset a store
    Unset {
        target: String,
        #[arg(long)]
        org: Option<String>,
    },
    /// Collect unreferenced blobs and old versions (or node per-cell cache with --cache)
    Gc {
        /// Optional target table or scope
        target: Option<String>,
        /// Collect node per-cell caches instead of store garbage
        #[arg(long)]
        cache: bool,
        /// Retention window before tombstoning (e.g. 7d, 24h, 0s)
        #[arg(long)]
        older_than: Option<String>,
        /// Report what would be tombstoned/deleted without mutating storage
        #[arg(long)]
        dry_run: bool,
        /// Sweep budget: duration (e.g. 30s, 5m) or max container count
        #[arg(long)]
        budget: Option<String>,
        /// Maximum bytes to process in this pass (e.g. 1GB, 512MB, 1048576)
        #[arg(long)]
        max_bytes: Option<String>,
    },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Project {
    /// Remove a project
    Rm { name: String },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Worker {
    /// Stop a worker
    Stop { name: String },
    /// Scale a worker
    Scale { name: String, count: u32 },
}

#[derive(Subcommand, Clone, PartialEq, Debug)]
pub(crate) enum Cluster {
    /// Remove a node from the cluster
    Rm { node: String },
    /// Print a cluster join token
    Token,
    /// Check cluster health
    Doctor,
    /// Update the cluster to a new version
    Update { version: String },
}

impl Cmd {
    /// Its request. A job id is checked here, after clap's own checks such as `--store`/`--cluster`.
    pub(crate) fn rpc(self) -> Result<Rpc> {
        let id = |job: String| job.parse::<JobId>();
        Ok(match self {
            Cmd::Sql { query, sql } => {
                Rpc::Sql { query: sql.unwrap_or(query), params: "null".into(), ir: None }
            }
            Cmd::Status { job } => Rpc::Status { job: id(job)? },
            Cmd::Table(Table::Mv { old, new }) => Rpc::Rename { old, new },
            Cmd::Job(Job::Wait { job, timeout }) => {
                Rpc::Wait { job: id(job)?, timeout_ms: timeout.map(|t| (t * 1e3) as u64) }
            }
            Cmd::Job(Job::Cancel { job }) => Rpc::Cancel { job: id(job)? },
            Cmd::Job(Job::Retry { job, only_errors, workers, filter }) => {
                Rpc::Retry { job: id(job)?, only_errors, workers, filter }
            }
            Cmd::Token(Token::Create { org, node, owner, hosts, policy }) => {
                let kind = match (node, owner) {
                    (true, _) => TokenKind::Node,
                    (_, true) => TokenKind::Owner,
                    _ => TokenKind::Client,
                };
                Rpc::TokenCreate { kind, org, hosts, policy: read_policy(policy)? }
            }
            Cmd::Token(Token::Revoke { id }) => Rpc::TokenRevoke { id },
            Cmd::Secret(Secret::Set { name }) => Rpc::SecretSet { name },
            Cmd::Secret(Secret::Rm { name }) => Rpc::SecretRm { name },
            Cmd::Store(Store::Set {
                target,
                org,
                role,
                endpoint,
                region,
                access_key,
                allow_http,
                default,
                ..
            }) => {
                let opts = StoreOptions { endpoint, region, access_key, allow_http, default };
                Rpc::StoreSet { target: role.unwrap_or(target), org, opts }
            }
            Cmd::Store(Store::Ls { org }) => Rpc::StoreLs { org },
            Cmd::Store(Store::Unset { target, org }) => Rpc::StoreUnset { target, org },
            Cmd::Store(Store::Gc { target, cache, .. }) => {
                if cache {
                    Rpc::CacheGc
                } else {
                    Rpc::Gc { target }
                }
            }
            Cmd::Project(Project::Rm { name }) => Rpc::ProjectRm { project: name },
            Cmd::Worker(Worker::Stop { name }) => Rpc::WorkerStop { name },
            Cmd::Worker(Worker::Scale { name, count }) => Rpc::WorkerScale { name, count },
            Cmd::Cluster(Cluster::Update { version }) => Rpc::Upgrade { version },
            Cmd::Cluster(Cluster::Doctor) => Rpc::Doctor,
            Cmd::Cluster(Cluster::Rm { node }) => Rpc::ClusterRm { node },
            Cmd::Cluster(Cluster::Token) => Rpc::ClusterToken,
        })
    }

    /// Whether it reads a secret from stdin, sent as the request body.
    pub(crate) fn reads_stdin(&self) -> bool {
        matches!(
            self,
            Cmd::Secret(Secret::Set { .. }) | Cmd::Store(Store::Set { secret_key_stdin: true, .. })
        )
    }

    /// Whether it acts on the cluster rather than one project.
    pub(crate) fn cluster_wide(&self) -> bool {
        matches!(
            self,
            Cmd::Token(_)
                | Cmd::Store(Store::Set { .. } | Store::Ls { .. } | Store::Unset { .. })
                | Cmd::Cluster(Cluster::Doctor)
        )
    }
}

/// The text of `--policy FILE`, for `fg token create` and `fg node`.
pub(crate) fn read_policy(file: Option<String>) -> Result<Option<String>> {
    let read =
        |f: String| std::fs::read_to_string(&f).map_err(|e| Error::Invalid(format!("--policy {f}: {e}")));
    file.map(read).transpose()
}

#[cfg(test)]
#[path = "tests/cli.rs"]
mod tests;
