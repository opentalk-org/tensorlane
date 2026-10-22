//! The `fg` binary: CLI dispatch over the features. It holds no feature logic.

#![recursion_limit = "256"]

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use fg_catalog::Catalog;
use fg_sql::{Params, Snapshot, SqlEngine};
use fg_store::Store;
use fg_tables::Tables;
use futures::TryStreamExt;

#[derive(Parser)]
#[command(
    name = "fg",
    about = "Fieldgraph: streaming dataflow over ordered, versioned tables"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Coordinator.
    Server {
        #[arg(long)]
        store: Option<String>,
    },
    /// Node runtime (one per machine; starts defined workers).
    Node {
        #[arg(long)]
        connect: Option<String>,
        #[arg(long)]
        runtime: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
    /// Start one worker process by hand.
    Worker {
        name: String,
        #[arg(long)]
        connect: String,
    },
    /// Store a secret for fg.secret(NAME).
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    /// Query from a shell.
    Sql { query: String },
    /// Apply retention now.
    Gc,
    /// Credentials (shared clusters).
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Use a client-owned bucket as the project store.
    Store {
        #[command(subcommand)]
        action: StoreAction,
    },
}

#[derive(Subcommand)]
enum SecretAction {
    Set { name: String },
}

#[derive(Subcommand)]
enum TokenAction {
    Create {
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        node: bool,
        #[arg(long)]
        hosts: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
}

#[derive(Subcommand)]
enum StoreAction {
    Set {
        project: String,
        #[arg(long)]
        role: String,
    },
}

/// A local project from `FG_PROJECT` and `FG_STORE` (default `~/.fieldgraph/<project>`).
async fn local_project() -> Result<(Store, Catalog)> {
    let project = std::env::var("FG_PROJECT").context("set FG_PROJECT to the project name")?;
    let store = match std::env::var("FG_STORE") {
        Ok(s) => s,
        Err(_) => format!(
            "{}/.fieldgraph/{project}",
            std::env::var("HOME").context("HOME is not set")?
        ),
    };
    let cache = PathBuf::from(std::env::var("HOME").unwrap_or_default())
        .join(".cache/fieldgraph")
        .join(&project);
    let store = Store::open(&store, &cache).await?;
    let dir = store
        .local_dir()
        .context("fg sql against a remote store needs a cluster")?
        .to_path_buf();
    let catalog = Catalog::open(
        &format!("sqlite://{}", dir.join("_catalog.sqlite").display()),
        &project,
        store.uri(),
    )
    .await?;
    Ok((store, catalog))
}

fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/".into()))
}

fn env_or(name: &str, default: impl Into<String>) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// `fg server`: the coordinator. `FG_LISTEN` (default `0.0.0.0:7333`) is where clients and
/// nodes connect, `FG_CATALOG` a Postgres URL (default: SQLite in each project's store),
/// `FG_STATE_DIR` holds the cluster's certificate authority.
async fn server(store: Option<String>) -> Result<()> {
    let store = store.unwrap_or_else(|| home().join(".fieldgraph/cluster").display().to_string());
    let state = PathBuf::from(env_or(
        "FG_STATE_DIR",
        home().join(".fieldgraph/server").display().to_string(),
    ));
    let server = fg_jobs::Server::new(fg_jobs::ServerOptions {
        store_root: store.clone(),
        catalog: std::env::var("FG_CATALOG").ok(),
        listen: env_or("FG_LISTEN", "0.0.0.0:7333"),
        state_dir: state.clone(),
        cache_dir: home().join(".cache/fieldgraph/server"),
    })?;
    let addr = server.start().await?;
    println!(
        "fg server on {addr}, store {store}, CA {}",
        state.join("tls/ca.pem").display()
    );
    std::future::pending::<()>().await;
    Ok(())
}

/// The cluster CA: `FG_CA` (a PEM file), else `~/.fieldgraph/ca.pem`.
fn cluster_ca() -> Result<String> {
    let path = std::env::var("FG_CA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| home().join(".fieldgraph/ca.pem"));
    std::fs::read_to_string(&path)
        .with_context(|| format!("reading the cluster CA {} (set FG_CA)", path.display()))
}

fn machine_resources() -> fg_protocol::Resources {
    let cpu = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    let gpu = std::fs::read_dir("/dev")
        .map(|d| {
            d.flatten()
                .filter(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    n.strip_prefix("nvidia")
                        .is_some_and(|r| !r.is_empty() && r.chars().all(|c| c.is_ascii_digit()))
                })
                .count()
        })
        .unwrap_or(0) as f64;
    let memory_bytes = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|m| {
            m.lines()
                .find_map(|l| l.strip_prefix("MemTotal:"))
                .and_then(|v| v.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        })
        .map_or(0, |kb| kb * 1024);
    fg_protocol::Resources {
        cpu,
        gpu,
        memory_bytes,
    }
}

/// `fg node`: the node runtime of this machine. `FG_HOST_ID` (default: the host name) and
/// `FG_HOST_LABELS` (comma-separated) identify it; `FG_NODE_LISTEN` (default `0.0.0.0:0`)
/// is its data port; `FG_PYTHON` the Python with `fieldgraph` installed.
async fn node(
    connect: Option<String>,
    runtime: Option<String>,
    policy: Option<PathBuf>,
) -> Result<()> {
    if policy.is_some() {
        bail!("fg node --policy: host policies are not implemented yet");
    }
    let connect = connect.context("fg node needs --connect fg://host:port")?;
    let mode = fg_workers::Mode::parse(runtime.as_deref().unwrap_or("process"))?;
    let host = env_or(
        "FG_HOST_ID",
        fg_transport::tls::hostname().unwrap_or_default(),
    );
    let labels: Vec<String> = env_or("FG_HOST_LABELS", "")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let commit_ms: u64 = env_or("FG_COMMIT_INTERVAL_MS", "10000").parse()?;
    let config = fg_core::Config {
        commit_interval: std::time::Duration::from_millis(commit_ms),
        ..fg_core::Config::default()
    };
    fg_workers::NodeHost::run(fg_workers::NodeOptions {
        coordinator: fg_transport::Address::parse(&connect)?,
        mode,
        run_dir: PathBuf::from(env_or(
            "FG_NODE_DIR",
            home()
                .join(format!(".cache/fieldgraph/node-{host}"))
                .display()
                .to_string(),
        )),
        host,
        labels,
        listen: env_or("FG_NODE_LISTEN", "0.0.0.0:0"),
        cache_root: fg_workers::cache_root(),
        python: PathBuf::from(env_or("FG_PYTHON", "python3")),
        ca_pem: cluster_ca()?,
        token: std::env::var("FG_TOKEN").ok(),
        resources: machine_resources(),
        config,
        worker_idle: std::time::Duration::from_millis(
            env_or("FG_WORKER_IDLE_MS", "300000").parse()?,
        ),
    })
    .await?;
    Ok(())
}

/// `fg worker NAME --connect unix:///…/node.sock`: one worker process of `NAME` for the
/// project `FG_PROJECT`, started by hand. It adds a process to that worker on the node
/// runtime it connects to (the runtime's own `count` processes keep running).
fn worker(name: String, connect: String) -> Result<()> {
    let path = connect.strip_prefix("unix://").context(
        "fg worker connects to its node runtime's socket: --connect unix:///path/node.sock",
    )?;
    let project = std::env::var("FG_PROJECT").context("set FG_PROJECT to the worker's project")?;
    let python = env_or("FG_PYTHON", "python3");
    let err = std::os::unix::process::CommandExt::exec(
        std::process::Command::new(&python)
            .args(["-m", "fieldgraph.worker"])
            .env("FG_NODE_SOCKET", path)
            .env("FG_WORKER_NAME", &name)
            .env("FG_PROJECT", project),
    );
    bail!("starting {python}: {err}")
}

#[tokio::main]
async fn main() -> Result<()> {
    fg_core::init_logging();
    match Cli::parse().command {
        Command::Sql { query } => {
            let (store, catalog) = local_project().await?;
            let engine = SqlEngine::new(Arc::new(Tables::new(store)), catalog);
            let mut stream = engine
                .query(&query, &Params::None, &Snapshot::default())
                .await?;
            let format = std::env::var("FG_SQL_FORMAT").unwrap_or_else(|_| "table".into());
            let out = std::io::stdout().lock();
            match format.as_str() {
                "csv" => {
                    let mut w = arrow::csv::WriterBuilder::new()
                        .with_header(true)
                        .build(out);
                    while let Some(b) = stream.try_next().await? {
                        w.write(&b)?;
                    }
                }
                "json" => {
                    let mut w = arrow::json::LineDelimitedWriter::new(out);
                    while let Some(b) = stream.try_next().await? {
                        w.write(&b)?;
                    }
                    w.finish()?;
                }
                "table" => {
                    let batches: Vec<_> = stream.try_collect().await?;
                    println!("{}", arrow::util::pretty::pretty_format_batches(&batches)?);
                }
                other => bail!("FG_SQL_FORMAT={other}: use table, csv or json"),
            }
        }
        Command::Gc => {
            let (store, catalog) = local_project().await?;
            let retention = match std::env::var("FG_RETENTION") {
                Ok(r) => fg_cache::parse_retention(&r)?,
                Err(_) => fg_cache::DEFAULT_RETENTION,
            };
            let report = fg_cache::collect(&Tables::new(store), &catalog, retention).await?;
            println!(
                "collected {} jobs, {} versions ({} bytes), {} cache entries, {} blobs",
                report.jobs_collected.len(),
                report.versions_removed,
                report.bytes_removed,
                report.cache_entries_removed,
                report.blobs_removed
            );
            for c in &report.columns_dropped {
                println!("dropped removed column {c}");
            }
        }
        Command::Secret {
            action: SecretAction::Set { name },
        } => {
            let (_, catalog) = local_project().await?;
            let mut value = String::new();
            std::io::stdin().read_line(&mut value)?;
            fg_secrets::SecretStore::open(catalog)?
                .set(&name, value.trim_end_matches(['\n', '\r']))
                .await?;
        }
        Command::Server { store } => server(store).await?,
        Command::Node {
            connect,
            runtime,
            policy,
        } => node(connect, runtime, policy).await?,
        Command::Worker { name, connect } => worker(name, connect)?,
        Command::Token { .. } => bail!("fg token is not implemented yet"),
        Command::Store { .. } => bail!("fg store is not implemented yet"),
    }
    Ok(())
}
