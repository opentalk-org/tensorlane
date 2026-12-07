//! The client commands (docs/contract/cli.md): `Cmd`, one variant per command, its doc comment
//! the help. A parsed command becomes one `Rpc`; the reply prints as JSON or text.

use clap::Subcommand;
use fg_model::ids::JobId;
use fg_model::record::JobState;
use fg_model::rpc::{GcReport, Reply, Rpc, StoreOptions, TokenKind};
use fg_model::{Error, Result};
use serde::Serialize;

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

fn json(v: &impl Serialize) -> String {
    serde_json::to_string(v).expect("plain data serializes")
}

/// `fg wait` and `fg status` as JSON: the job (for `wait`), its state and its error.
#[derive(Serialize)]
struct Ended<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    job: Option<String>,
    status: String,
    error: Option<&'a str>,
}

fn state(s: JobState) -> String {
    format!("{s:?}").to_lowercase()
}

/// `fg wait`'s exit code (docs/contract/cli.md).
pub(crate) fn exit_code(s: JobState) -> i32 {
    match s {
        JobState::Succeeded => 0,
        JobState::Failed | JobState::Cancelled => 1,
        JobState::Queued | JobState::Running => 2,
        JobState::Partial => 3,
    }
}

/// The reply as printed, and the exit code.
pub(crate) fn print(rpc: &Rpc, reply: &Reply) -> (String, i32) {
    match (rpc, reply) {
        (Rpc::Wait { job, .. }, Reply::State(s)) => {
            (json(&Ended { job: Some(job.to_string()), status: state(*s), error: None }), exit_code(*s))
        }
        (_, Reply::Status { state: s, error }) => {
            (json(&Ended { job: None, status: state(*s), error: error.as_deref() }), 0)
        }
        (_, Reply::State(s)) => (state(*s), 0),
        (_, Reply::Job(job)) => (job.to_string(), 0),
        (_, Reply::Token { id, secret }) => (json(&serde_json::json!({"id": id, "secret": secret})), 0),
        (_, Reply::Gc(r)) => (gc(r), 0),
        (_, Reply::Doctor(checks)) => {
            let line = |c: &fg_model::rpc::Check| {
                format!("{} {}: {}", ["FAIL", "ok"][c.ok as usize], c.name, c.detail)
            };
            let ok = checks.iter().all(|c| c.ok);
            (checks.iter().map(line).collect::<Vec<_>>().join("\n"), (!ok) as i32)
        }
        (_, Reply::Json(text) | Reply::Diagram(text)) => (text.clone(), 0),
        (_, Reply::Done) => (String::new(), 0),
        (_, other) => (format!("{other:?}"), 0),
    }
}

/// `FG_SQL_FORMAT` (`table`, `csv` or `json`; default `table`).
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Format {
    Table,
    Csv,
    Json,
}

impl Format {
    pub(crate) fn from_env(value: Option<&str>) -> Result<Format> {
        match value.unwrap_or("table") {
            "table" => Ok(Format::Table),
            "csv" => Ok(Format::Csv),
            "json" => Ok(Format::Json),
            other => Err(Error::Invalid(format!("FG_SQL_FORMAT={other:?}: use table, csv or json"))),
        }
    }
}

/// Query rows as text: JSON lines with null keys kept, CSV with a header, or aligned columns.
pub(crate) fn rows(format: Format, batches: &[fg_embed::RecordBatch]) -> Result<String> {
    let mut lines = vec![];
    let mut w = arrow_json::WriterBuilder::new()
        .with_explicit_nulls(true)
        .build::<_, arrow_json::writer::LineDelimited>(&mut lines);
    batches.iter().try_for_each(|b| w.write(b))?;
    w.finish()?;
    let text = String::from_utf8(lines).map_err(|e| Error::Failed(format!("rows: {e}")))?;
    if format == Format::Json {
        return Ok(text.trim_end().to_owned());
    }
    let names: Vec<String> = match batches.first() {
        Some(b) => b.schema().fields().iter().map(|f| f.name().clone()).collect(),
        None => return Ok(String::new()),
    };
    let cell = |v: &serde_json::Value| match v {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => Some(s.clone()),
        v => Some(v.to_string()),
    };
    let mut table = vec![names.clone()];
    for line in text.lines() {
        let row: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(line).map_err(|e| Error::Failed(format!("rows: {e}")))?;
        let null = if format == Format::Csv { "" } else { "NULL" };
        table.push(names.iter().map(|n| row.get(n).and_then(cell).unwrap_or_else(|| null.into())).collect());
    }
    Ok(match format {
        Format::Csv => table
            .iter()
            .map(|r| r.iter().map(|c| csv_cell(c)).collect::<Vec<_>>().join(","))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => {
            let widths: Vec<usize> = (0..names.len())
                .map(|i| table.iter().map(|r| r[i].chars().count()).max().unwrap_or(0))
                .collect();
            let line = |r: &Vec<String>| {
                let cells = r.iter().zip(&widths).map(|(c, w)| format!("{c:<w$}"));
                cells.collect::<Vec<_>>().join("  ").trim_end().to_owned()
            };
            table.iter().map(line).collect::<Vec<_>>().join("\n")
        }
    })
}

fn csv_cell(c: &str) -> String {
    match c.contains([',', '"', '\n', '\r']) {
        true => format!("\"{}\"", c.replace('"', "\"\"")),
        false => c.to_owned(),
    }
}

fn gc(r: &GcReport) -> String {
    let mut out = format!(
        "collected {} jobs, forgot {}, removed {} versions ({} bytes), {} cache entries, {} blobs, \
         {} copies, {} workers",
        r.jobs_collected,
        r.jobs_forgotten,
        r.versions_removed,
        r.bytes_removed,
        r.cache_entries_removed,
        r.blobs_removed,
        r.copies_removed,
        r.workers_removed
    );
    for c in &r.columns_dropped {
        out += &format!("\ndropped column {c}");
    }
    out
}

#[cfg(test)]
#[path = "tests/cli.rs"]
mod tests;
