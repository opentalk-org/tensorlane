//! The `fg` CLI: dispatch over the features. It holds no feature logic. The `fg` binary
//! and the `fg` script of the Python package (`fieldgraph._native.cli`) both run [`main`].

#![recursion_limit = "256"]

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use fg_protocol::transport::{Address, Peer};
use fg_store::{BlockCache, Catalog, Store, Tables};
use serde_json::{Value, json};

/// glibc's per-thread arenas keep freed memory of the many Lance IO threads: at 4M rows of a
/// volume run the coordinator held 1.6 GB RSS for a 475 MB heap peak (benches/README.md).
/// Release only: a debug build links std dynamically (`crates/deps-dylib`), and every
/// allocation goes to glibc's malloc inside `libstd.so`, which `fg_core::MEMORY_SETTINGS`
/// tunes instead.
#[cfg(not(debug_assertions))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(
    name = "fg",
    version,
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
        /// The coordinator, `fg://host:port`.
        #[arg(long)]
        connect: Option<String>,
        /// How workers run here: `process` (default), `docker` or `k3s`.
        #[arg(long)]
        runtime: Option<String>,
        /// A host policy file: the ops, op keys and envs this host accepts.
        #[arg(long)]
        policy: Option<PathBuf>,
        /// Memory for everything on this node, its worker processes included: a size
        /// (`64GB`, `512MB`) or a percent of the machine's (`80%`). Default: the node's
        /// cgroup limit, else all of the machine's memory.
        #[arg(long)]
        memory: Option<String>,
        /// List this machine's missing system dependencies (C compiler, Python headers,
        /// open-file limit, nvrtc when it has GPUs) and exit 1 when one is missing.
        #[arg(long)]
        check: bool,
    },
    /// Worker processes of a project's worker on a cluster.
    Worker {
        #[command(subcommand)]
        action: WorkerAction,
    },
    /// Remove a project.
    Project {
        #[command(subcommand)]
        action: ProjectAction,
    },
    /// Store a secret for fg.secret(NAME).
    Secret {
        #[command(subcommand)]
        action: SecretAction,
    },
    /// Query from a shell: a local project (`FG_PROJECT`, `FG_STORE`), or one on the
    /// cluster `FG_CLUSTER=fg://host:port` (with `FG_TOKEN`, `FG_CA`).
    Sql { query: String },
    /// Apply retention now (the coordinator and test mode apply it every hour): to a local
    /// project (`FG_PROJECT`, `FG_STORE`), or one on the cluster `FG_CLUSTER`. The window
    /// is `FG_RETENTION` (default 7d). With TARGET (a table or view, `cache:<op>`, or a
    /// job, which is dropped first as `p.drop(job)`), TARGET's data goes now, as with no
    /// window.
    Gc { target: Option<String> },
    /// Print the project's graph as JSON, the data the metrics viewer draws: everything
    /// the project defines (every job's definitions, and the tables and views declared
    /// with no job), each op's and view's latest run in `run` (null: never run); or with
    /// JOB what that job ran, its `status`, `error` and per-op counters (`ops`: rows_in,
    /// done, cached, failed). The store, cluster and project default to `FG_STORE`,
    /// `FG_CLUSTER` and `FG_PROJECT`, as for `fg sql`.
    Graph {
        job: Option<String>,
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        /// First rows of each stored table and computed column shown in its box.
        #[arg(long, default_value_t = 2)]
        rows: usize,
    },
    /// Wait until JOB ends, then print `{"job", "status", "error"}` as JSON. Exits 0 when it
    /// succeeded, 1 when it failed or was cancelled, 2 when it still runs after `--timeout`
    /// seconds, 3 when it ended partial (some rows failed: `fg.errors`). The store, cluster
    /// and project default as for `fg graph`.
    Wait {
        job: String,
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long)]
        timeout: Option<f64>,
    },
    /// Serve the graph `fg graph` prints as a page, with live counters, estimated rows/s
    /// and cache hits per op, and what the store holds. It prints the page's URL with a
    /// token every request needs. The store, cluster and project default as for
    /// `fg graph`.
    Ui {
        #[arg(long, conflicts_with = "cluster")]
        store: Option<String>,
        #[arg(long)]
        cluster: Option<String>,
        #[arg(long)]
        project: Option<String>,
        #[arg(long, default_value_t = 7766)]
        port: u16,
        /// The address to listen on; another than 127.0.0.1 (`0.0.0.0` for every interface)
        /// serves other machines, over plain HTTP, the token guarding every request.
        #[arg(long, default_value = "127.0.0.1")]
        listen: std::net::IpAddr,
    },
    /// Credentials (shared clusters).
    Token {
        #[command(subcommand)]
        action: TokenAction,
    },
    /// Let organization ORG (`public`: every organization) read table T of project P of
    /// your organization on the cluster `FG_CLUSTER`, in SQL as `<org>.P.T`; `--revoke`
    /// takes it back. An owner token names the project `org.P`.
    Share {
        /// P.T
        table: String,
        #[arg(long)]
        to: String,
        #[arg(long)]
        revoke: bool,
    },
    /// Use a client-owned bucket as the organization's store.
    Store {
        #[command(subcommand)]
        action: StoreAction,
    },
    /// Run fieldgraph VERSION (`latest`: the newest uv finds) on the cluster `FG_CLUSTER`,
    /// with the owner's token: the coordinator installs it into the Python of its `fg`
    /// script and restarts on it; each node runtime does the same once it holds no work,
    /// and gets no new work until then. Prints `{"version", "coordinator"}`.
    Update { version: String },
}

#[derive(Subcommand)]
enum WorkerAction {
    /// Start one worker process of NAME for `FG_PROJECT` by hand: `--connect fg://host:port`
    /// (a node's data port, with `FG_CLUSTER`, `FG_TOKEN` and `FG_CA`) or
    /// `unix:///…/node.sock`.
    Start {
        name: String,
        #[arg(long)]
        connect: String,
    },
    /// Stop the processes of worker NAME of `FG_PROJECT` on every node of the cluster
    /// `FG_CLUSTER` now, those started by hand too, instead of after `FG_WORKER_IDLE_MS`.
    /// Fails, stopping nothing, while a job holds them. A later job starts them again.
    Stop { name: String },
}

#[derive(Subcommand)]
enum ProjectAction {
    /// Remove project P (`FG_STORE` locally, else on `FG_CLUSTER`): its tables, caches,
    /// blobs, secrets and every system table row. Refused while a job of it is queued or
    /// running.
    Rm { project: String },
}

#[derive(Subcommand)]
enum SecretAction {
    /// The value is read from stdin (never an argument, so `ps` cannot see it). With
    /// `FG_CLUSTER`, it goes to that cluster's secret store for `FG_PROJECT`.
    Set { name: String },
    /// Remove secret NAME (of `FG_PROJECT`, on `FG_CLUSTER` if set): calls that name it
    /// fail from then on as if it was never set.
    Rm { name: String },
}

#[derive(Subcommand)]
enum TokenAction {
    /// Print a new token. `--org O`: a client of organization O (define, run and query its
    /// projects). `--node --hosts H`: an operator node token (every organization, host
    /// labels H, within `--policy F`); with `--org O` too, a node token for O only.
    /// `--owner`: the cluster owner's client token (any project, named `org.project`;
    /// every organization's projects and nodes in `fg.projects` and `fg.nodes`). Run it
    /// where `fg server` runs (it writes `FG_STATE_DIR`).
    Create {
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        node: bool,
        #[arg(long)]
        owner: bool,
        #[arg(long)]
        hosts: Option<String>,
        #[arg(long)]
        policy: Option<PathBuf>,
    },
    /// Revoke a token by its id (the part after `fgt_`, before `_`), and the node
    /// certificates issued to it: every connection that presents it is refused from then
    /// on. Run it where `fg server` runs.
    Revoke { id: String },
}

#[derive(Subcommand)]
enum StoreAction {
    /// Register a store: either an org-level IAM role (`fg store set ORG --role ARN`) or a
    /// URI prefix (`fg store set s3://bucket --endpoint URL --region R --access-key K`,
    /// reading the secret key from stdin; or `--role ARN`). Add `--default` to make the URI
    /// the organization's default bucket. With `FG_CLUSTER`, updates the running coordinator
    /// live without restarting it.
    Set {
        /// Organization name (with `--role`) or store URI prefix (`s3://bucket`, `gs://...`).
        target: String,
        #[arg(long)]
        org: Option<String>,
        #[arg(long)]
        role: Option<String>,
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long)]
        region: Option<String>,
        #[arg(long)]
        access_key: Option<String>,
        #[arg(long)]
        secret_key_stdin: bool,
        #[arg(long)]
        allow_http: bool,
        #[arg(long)]
        default: bool,
    },
    /// List registered stores (never prints secret keys). With `FG_CLUSTER`, queries the
    /// coordinator live.
    Ls {
        #[arg(long)]
        org: Option<String>,
    },
    /// Remove an organization's client-owned store (`fg store unset ORG`) or a URI prefix
    /// (`fg store unset s3://bucket [--org ORG]`). Their data stays in the bucket.
    Unset {
        target: String,
        #[arg(long)]
        org: Option<String>,
    },
}

// ---- helpers ----

/// The project: `project`, else `FG_PROJECT`.
fn project_name(project: Option<String>) -> Result<String> {
    project
        .or_else(|| std::env::var("FG_PROJECT").ok())
        .context("set FG_PROJECT to the project name")
}

/// `$XDG_CACHE_HOME/fieldgraph/<project>` (default `~/.cache/fieldgraph/<project>`):
/// the project's disk cache on this machine, matching `Project.__init__`.
fn project_cache(project: &str) -> PathBuf {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home().join(".cache"));
    base.join("fieldgraph").join(project)
}

/// The store URI of a local project: `store`, else `FG_STORE`, else `~/.fieldgraph/<project>`.
fn store_uri(project: &str, store: Option<String>) -> String {
    store
        .or_else(|| std::env::var("FG_STORE").ok())
        .unwrap_or_else(|| {
            home()
                .join(".fieldgraph")
                .join(project)
                .display()
                .to_string()
        })
}

/// A local project (`project`, else `FG_PROJECT`) in `store`, else `FG_STORE`, else
/// `~/.fieldgraph/<project>`; its catalog at `FG_CATALOG`, else SQLite in the store.
/// Tables kept in other stores (`store=` a URI) are placed from the catalog.
async fn local_project(
    project: Option<String>,
    store: Option<String>,
) -> Result<(String, Tables, Arc<Catalog>)> {
    let project = project_name(project)?;
    let uri = store_uri(&project, store);
    let limit = match std::env::var("FG_DISK_CACHE") {
        Ok(s) => fg_core::parse_size(&s)?,
        Err(_) => fg_store::disk::DEFAULT_LIMIT,
    };
    let cache = BlockCache::open(&project_cache(&project), limit)?;
    let store = Store::open(&uri, None, cache).await?;
    let dir = store
        .local
        .clone()
        .context("a remote store is reached through its cluster: set FG_CLUSTER")?;
    let url = std::env::var("FG_CATALOG")
        .unwrap_or_else(|_| format!("sqlite://{}", dir.join("_catalog.sqlite").display()));
    let catalog = Arc::new(Catalog::open(&url).await?);
    let tables = Tables::new(Arc::new(store));
    tables.load_placement(&catalog, &project).await?;
    Ok((project, tables, catalog))
}

/// The coordinator's state directory (CA, tokens): `FG_STATE_DIR`.
fn state_dir() -> PathBuf {
    PathBuf::from(env_or(
        "FG_STATE_DIR",
        home().join(".fieldgraph/server").display().to_string(),
    ))
}

/// A client connection to the cluster at `address`, for `project` (else `FG_PROJECT`).
async fn cluster_client(address: &str, project: Option<String>) -> Result<Arc<Peer>> {
    coordinator(address, "client", project_name(project)?).await
}

/// A connection to the coordinator at `address` in `role`, with `FG_TOKEN` (else the
/// token in `~/.fieldgraph/credentials`).
async fn coordinator(address: &str, role: &str, project: String) -> Result<Arc<Peer>> {
    let token = std::env::var("FG_TOKEN").ok().or_else(|| {
        let creds = std::fs::read(home().join(".fieldgraph/credentials")).ok()?;
        let v: Value = serde_json::from_slice(&creds).ok()?;
        v["token"].as_str().map(str::to_string)
    });
    let hello = fg_protocol::transport::client_hello(role, &project, token, "rust");
    let tls = fg_protocol::transport::tls::client_config(&cluster_ca()?, None)?;
    let (conn, h) =
        fg_protocol::transport::dial(&Address::parse(address)?, hello, Some(tls)).await?;
    Ok(Peer::start(vec![conn], h).0)
}

/// `--cluster`, else `FG_CLUSTER` unless `--store` names a local store.
fn cluster_of(store: &Option<String>, cluster: Option<String>) -> Option<String> {
    match store {
        Some(_) => None,
        None => cluster.or_else(|| std::env::var("FG_CLUSTER").ok()),
    }
}

/// This machine's host name, for a URL other machines open.
fn machine_name() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|h| h.trim().to_string())
        .unwrap_or_else(|_| "localhost".into())
}

fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/".into()))
}

fn env_or(name: &str, default: impl Into<String>) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// The cluster CA: `FG_CA` (a PEM file), else `~/.fieldgraph/ca.pem`.
fn cluster_ca() -> Result<String> {
    let path = std::env::var("FG_CA")
        .map(PathBuf::from)
        .unwrap_or_else(|_| home().join(".fieldgraph/ca.pem"));
    std::fs::read_to_string(&path)
        .with_context(|| format!("reading the cluster CA {} (set FG_CA)", path.display()))
}

/// This machine's CPUs and GPUs, and the node's memory limit.
fn machine_resources(memory_bytes: u64) -> fg_protocol::Resources {
    let cpu = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    let gpu_memory = fg_core::machine_gpus();
    // The node replaces `memory_free` with its own nvidia-smi query at join.
    let gpus = gpu_memory
        .iter()
        .enumerate()
        .map(|(i, m)| fg_protocol::GpuDevice {
            index: i as u32,
            memory_total: *m,
            memory_free: *m,
        })
        .collect();
    fg_protocol::Resources {
        cpu,
        gpu: gpu_memory.len() as f64,
        memory_bytes,
        gpus,
    }
}

/// The run directory of `fg node`: `FG_NODE_DIR`, else `~/.cache/fieldgraph/node-<host>`.
fn node_dir(host: &str) -> PathBuf {
    PathBuf::from(env_or(
        "FG_NODE_DIR",
        home()
            .join(format!(".cache/fieldgraph/node-{host}"))
            .display()
            .to_string(),
    ))
}

/// `FG_HOST_ID`, else the host name.
fn host_id() -> String {
    env_or(
        "FG_HOST_ID",
        fg_protocol::transport::tls::hostname().unwrap_or_default(),
    )
}

/// Lance's writer settings for `fg server` and `fg node` (spec 3.16, §10 "Env vars"), each
/// only when the user's environment does not set it; `main` puts them in its re-exec
/// environment.
fn lance_env(args: &[OsString]) -> Vec<(String, String)> {
    let state = match args.get(1).and_then(|a| a.to_str()) {
        Some("server") => state_dir(),
        Some("node") => node_dir(&host_id()),
        _ => return vec![],
    };
    fg_core::lance_settings(&state)
        .into_iter()
        .filter(|(k, _)| std::env::var_os(k).is_none())
        .map(|(k, v)| (k.to_string(), v))
        .collect()
}

// ---- entry ----

/// Run `fg` with `args` (the program name first). Restarts the process first when the
/// memory settings, the thread stack a static TLS reserve needs, or Lance's writer
/// settings are unset.
pub fn main(args: Vec<OsString>) -> Result<()> {
    let mut unset: Vec<(String, String)> = fg_core::MEMORY_SETTINGS
        .iter()
        .filter(|(k, _)| std::env::var_os(k).is_none())
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    // Every thread's stack, tokio's included, holds the static TLS reserve too.
    if let Some(stack) = fg_core::thread_stack()
        && std::env::var_os("RUST_MIN_STACK").is_none()
    {
        unset.push(("RUST_MIN_STACK".into(), stack.to_string()));
    }
    unset.extend(lance_env(&args));
    if !unset.is_empty() {
        use std::os::unix::process::CommandExt;
        let mut args = std::env::args_os();
        let exe = std::env::current_exe().unwrap_or_else(|_| "/proc/self/exe".into());
        let err = std::process::Command::new(exe)
            .arg0(args.next().unwrap_or_else(|| "fg".into()))
            .args(args)
            .envs(unset)
            .exec();
        bail!("restarting fg with its memory settings: {err}");
    }
    // Each thread keeps memory it freed for reuse; blocking threads (Lance's local IO) are
    // capped at one per core so that kept memory does not grow with a run's length.
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(cores)
        .build()?
        .block_on(run(args))
}

async fn run(args: Vec<OsString>) -> Result<()> {
    fg_core::init_logging();
    match Cli::parse_from(args).command {
        Command::Server { store } => cmd_server(store).await?,
        Command::Node { check: true, .. } => cmd_node_check()?,
        Command::Node {
            connect,
            runtime,
            policy,
            memory,
            check: false,
        } => cmd_node(connect, runtime, policy, memory).await?,
        Command::Worker {
            action: WorkerAction::Start { name, connect },
        } => cmd_worker_start(name, connect).await?,
        Command::Worker {
            action: WorkerAction::Stop { name },
        } => cmd_worker_stop(name).await?,
        Command::Project {
            action: ProjectAction::Rm { project },
        } => cmd_project_rm(project).await?,
        Command::Secret {
            action: SecretAction::Set { name },
        } => cmd_secret_set(name).await?,
        Command::Secret {
            action: SecretAction::Rm { name },
        } => cmd_secret_rm(name).await?,
        Command::Sql { query } => cmd_sql(query).await?,
        Command::Gc { target } => cmd_gc(target).await?,
        Command::Graph {
            job,
            store,
            cluster,
            project,
            rows,
        } => {
            print!("{}", cmd_graph(job, store, cluster, project, rows).await?)
        }
        Command::Wait {
            job,
            store,
            cluster,
            project,
            timeout,
        } => cmd_wait(job, store, cluster, project, timeout).await?,
        Command::Ui {
            store,
            cluster,
            project,
            port,
            listen,
        } => cmd_ui(store, cluster, project, port, listen).await?,
        Command::Token {
            action:
                TokenAction::Create {
                    org,
                    node,
                    owner,
                    hosts,
                    policy,
                },
        } => cmd_token_create(org, node, owner, hosts, policy)?,
        Command::Token {
            action: TokenAction::Revoke { id },
        } => cmd_token_revoke(id)?,
        Command::Share { table, to, revoke } => cmd_share(table, to, revoke).await?,
        Command::Store {
            action:
                StoreAction::Set {
                    target,
                    org,
                    role,
                    endpoint,
                    region,
                    access_key,
                    secret_key_stdin,
                    allow_http,
                    default,
                },
        } => {
            cmd_store_set(
                target,
                org,
                role,
                endpoint,
                region,
                access_key,
                secret_key_stdin,
                allow_http,
                default,
            )
            .await?
        }
        Command::Store {
            action: StoreAction::Ls { org },
        } => cmd_store_ls(org).await?,
        Command::Store {
            action: StoreAction::Unset { target, org },
        } => cmd_store_unset(target, org).await?,
        Command::Update { version } => cmd_update(version).await?,
    }
    Ok(())
}

// ---- one handler per command ----

/// `fg server`: the coordinator. `FG_LISTEN` (default `0.0.0.0:7333`) is where clients and
/// nodes connect, `FG_CATALOG` a Postgres URL (default: SQLite in each project's store),
/// `FG_STATE_DIR` holds the cluster's certificate authority and the catalogs and disk caches of
/// projects in client-owned stores (`projects/<project>/`).
async fn cmd_server(store: Option<String>) -> Result<()> {
    let store = store.unwrap_or_else(|| home().join(".fieldgraph/cluster").display().to_string());
    let state = state_dir();
    let listen = env_or("FG_LISTEN", "0.0.0.0:7333");
    let listen = if listen.contains("://") {
        listen
    } else {
        format!("fg://{listen}")
    };
    let server = fg_coordinator::Server::new(fg_coordinator::ServerOptions {
        store_root: store.clone(),
        catalog: std::env::var("FG_CATALOG").ok(),
        listen: Address::parse(&listen)?,
        state_dir: state.clone(),
        cache_dir: state.join("projects"),
    })
    .await?;
    let addr = server.start().await?;
    let ca_path = state.join("tls/ca.pem");
    register_cluster(&format!("fg://{addr}"), &store, &ca_path);
    println!(
        "fg server on fg://{addr}, store {store}, CA {}",
        ca_path.display()
    );
    std::future::pending::<()>().await;
    Ok(())
}

/// Best-effort record of a running `fg server` in `~/.fieldgraph/registry.json` for `metrics-viewer`.
fn register_cluster(cluster: &str, store: &str, ca: &std::path::Path) {
    if std::env::var("FG_NO_REGISTRY").as_deref() == Ok("1") {
        return;
    }
    let dir = home().join(".fieldgraph");
    if std::fs::create_dir_all(&dir).is_err() {
        return;
    }
    let path = dir.join("registry.json");
    let mut data: Value = std::fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .filter(|v: &Value| v.is_object())
        .unwrap_or_else(|| json!({"projects": {}, "clusters": {}}));
    if !data["projects"].is_object() {
        data["projects"] = json!({});
    }
    if !data["clusters"].is_object() {
        data["clusters"] = json!({});
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    data["clusters"][cluster] = json!({
        "cluster": cluster,
        "store": store,
        "ca": ca.display().to_string(),
        "pid": std::process::id(),
        "updated": now,
    });
    let tmp = dir.join(format!(".registry.{}.tmp", std::process::id()));
    if let Ok(bytes) = serde_json::to_vec_pretty(&data)
        && std::fs::write(&tmp, bytes).is_ok()
    {
        let _ = std::fs::rename(&tmp, &path);
    }
}

/// `fg node`: the node runtime of this machine. `FG_HOST_ID` (default: the host name) and
/// `FG_HOST_LABELS` (comma-separated) identify it; `FG_NODE_LISTEN` (default `0.0.0.0:0`)
/// is its data port; `FG_PYTHON` the Python with `fieldgraph` installed.
async fn cmd_node(
    connect: Option<String>,
    runtime: Option<String>,
    policy: Option<PathBuf>,
    memory: Option<String>,
) -> Result<()> {
    let machine = fg_core::machine_memory() as u64;
    let memory_limit = match memory {
        Some(m) => fg_core::parse_limit(&m, machine)?,
        None => machine,
    };
    let policy = policy
        .map(|p| fg_store::auth::policy::Policy::load(&p))
        .transpose()?;
    let connect = connect.context("fg node needs --connect fg://host:port")?;
    let mode = fg_node::Mode::parse(runtime.as_deref().unwrap_or("process"))?;
    let host = host_id();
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
    let run_dir = node_dir(&host);
    // plan gap: `NodeHost::run`'s `ready` carries only the data address, not the node id
    // today's line starts with; the host id stands in for it.
    let line = format!(
        "fg node {host} on {host} ({}): workers connect to unix://{}",
        mode.as_str(),
        run_dir.join("node.sock").display()
    );
    let tail = format!("labels {}", labels.join(","));
    let (ready, on_ready) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        if let Ok(addr) = on_ready.await {
            println!("{line}, peers to {addr}, {tail}");
        }
    });
    fg_node::NodeHost::run(
        fg_node::NodeOptions {
            coordinator: Address::parse(&connect)?,
            mode,
            run_dir,
            host,
            labels,
            listen: env_or("FG_NODE_LISTEN", "0.0.0.0:0"),
            cache_root: fg_node::cache_root(),
            python: PathBuf::from(env_or("FG_PYTHON", "python3")),
            ca_pem: cluster_ca()?,
            token: std::env::var("FG_TOKEN").ok(),
            policy,
            resources: machine_resources(memory_limit),
            config,
            worker_idle: std::time::Duration::from_millis(
                env_or("FG_WORKER_IDLE_MS", "300000").parse()?,
            ),
        },
        ready,
    )
    .await?;
    Ok(())
}

/// `fg node --check`: missing system dependencies (exit 1 when any), then the socket and
/// link values as notes.
fn cmd_node_check() -> Result<()> {
    let python = PathBuf::from(env_or("FG_PYTHON", "python3"));
    let missing = fg_node::check::missing(&python, fg_core::machine_gpus().len());
    for m in &missing {
        println!("missing: {m}");
    }
    for n in fg_node::check::network() {
        eprintln!("note: {n}");
    }
    if !missing.is_empty() {
        std::process::exit(1);
    }
    println!("fg node --check: nothing missing");
    Ok(())
}

/// `fg worker start --connect fg://host:port NAME`: one worker process of `NAME` for the project
/// `FG_PROJECT`, started by hand. It adds a process to that worker on the node runtime it
/// connects to (the runtime's own `count` processes keep running). `fg://host:port` is the
/// node's data port, on this machine or another: the worker presents a certificate the
/// coordinator `FG_CLUSTER` issues once to its node token `FG_TOKEN` (mutual TLS, with
/// the cluster CA `FG_CA`). `unix:///…/node.sock` is the node's socket on this machine.
async fn cmd_worker_start(name: String, connect: String) -> Result<()> {
    let project = std::env::var("FG_PROJECT").context("set FG_PROJECT to the worker's project")?;
    let python = env_or("FG_PYTHON", "python3");
    let mut cmd = std::process::Command::new(&python);
    cmd.args(["-m", "fieldgraph.workers"])
        .env("FG_WORKER_NAME", &name)
        .env("FG_PROJECT", &project);
    for (k, v) in fg_core::MEMORY_SETTINGS {
        if std::env::var(k).is_ok_and(|set| set == *v) {
            cmd.env_remove(k);
        }
    }
    if let Some(path) = connect.strip_prefix("unix://") {
        cmd.env("FG_NODE_SOCKET", path);
    } else {
        Address::parse(&connect)?;
        let cluster = std::env::var("FG_CLUSTER")
            .context("set FG_CLUSTER to the coordinator, which issues the worker's certificate")?;
        let mut identity: Value = coordinator(&cluster, "worker", project)
            .await?
            .call("worker_cert", &json!({"worker": name}))
            .await?;
        identity["ca"] = cluster_ca()?.into();
        cmd.env("FG_NODE_ADDRESS", &connect)
            .env("FG_WORKER_IDENTITY", identity.to_string());
    }
    let err = std::os::unix::process::CommandExt::exec(&mut cmd);
    bail!("starting {python}: {err}")
}

/// `fg worker stop NAME`: on every node of `FG_CLUSTER`.
async fn cmd_worker_stop(name: String) -> Result<()> {
    let address = std::env::var("FG_CLUSTER").context("fg worker stop needs FG_CLUSTER")?;
    let stopped: Value = cluster_client(&address, None)
        .await?
        .call("stop_worker", &json!({"worker": name}))
        .await?;
    println!("stopped {stopped} processes of worker {name}");
    Ok(())
}

/// `fg project rm P`: on `FG_CLUSTER`, else in the local store.
async fn cmd_project_rm(project: String) -> Result<()> {
    if let Ok(address) = std::env::var("FG_CLUSTER") {
        let _: Value = cluster_client(&address, Some(project))
            .await?
            .call("remove_project", &json!({}))
            .await?;
        return Ok(());
    }
    let (project, tables, catalog) = local_project(Some(project), None).await?;
    fg_store::gc::remove_project(&tables, &catalog, &project).await?;
    drop(tables);
    match std::fs::remove_dir_all(project_cache(&project)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e)?,
        _ => {}
    }
    Ok(())
}

/// `fg secret set NAME`: the value from one stdin line.
async fn cmd_secret_set(name: String) -> Result<()> {
    let mut value = String::new();
    std::io::stdin().read_line(&mut value)?;
    let value = value.trim_end_matches(['\n', '\r']);
    match std::env::var("FG_CLUSTER") {
        Ok(address) => {
            let _: Value = cluster_client(&address, None)
                .await?
                .call("set_secret", &json!({"name": name, "value": value}))
                .await?;
        }
        Err(_) => {
            let (project, _, catalog) = local_project(None, None).await?;
            fg_coordinator::secrets::SecretStore::open(catalog, &project)?
                .set(&name, value)
                .await?;
        }
    }
    Ok(())
}

/// `fg secret rm NAME`.
async fn cmd_secret_rm(name: String) -> Result<()> {
    match std::env::var("FG_CLUSTER") {
        Ok(address) => {
            let _: Value = cluster_client(&address, None)
                .await?
                .call("remove_secret", &json!({"name": name}))
                .await?;
        }
        Err(_) => {
            let (project, _, catalog) = local_project(None, None).await?;
            fg_coordinator::secrets::SecretStore::open(catalog, &project)?
                .remove(&name)
                .await?;
        }
    }
    Ok(())
}

/// Result batches of `fg sql`, through the same backends as `fg ui` (spec 8.2).
async fn query(sql: &str) -> Result<Vec<arrow::array::RecordBatch>> {
    Ok(backend(None, None, None)
        .await?
        .sql(sql.to_string(), Value::Null)
        .await?)
}

/// `fg sql QUERY`, printed as `FG_SQL_FORMAT` (table, csv or json).
async fn cmd_sql(sql: String) -> Result<()> {
    let format = std::env::var("FG_SQL_FORMAT").unwrap_or_else(|_| "table".into());
    if !matches!(format.as_str(), "table" | "csv" | "json") {
        bail!("FG_SQL_FORMAT={format}: use table, csv or json");
    }
    let batches = query(&sql).await?;
    let out = std::io::stdout().lock();
    match format.as_str() {
        "csv" => {
            let mut w = arrow::csv::WriterBuilder::new()
                .with_header(true)
                .build(out);
            for b in &batches {
                w.write(b)?;
            }
        }
        "json" => {
            let mut w = arrow::json::WriterBuilder::new()
                .with_explicit_nulls(true)
                .build::<_, arrow::json::writer::LineDelimited>(out);
            for b in &batches {
                w.write(b)?;
            }
            w.finish()?;
        }
        _ => println!("{}", arrow::util::pretty::pretty_format_batches(&batches)?),
    }
    Ok(())
}

/// `fg gc [TARGET]`: retention now, with the window of this process's `FG_RETENTION`.
async fn cmd_gc(target: Option<String>) -> Result<()> {
    let retention = std::env::var("FG_RETENTION").ok();
    let r: Value = match std::env::var("FG_CLUSTER") {
        Ok(address) => {
            cluster_client(&address, None)
                .await?
                .call("gc", &json!({"target": target, "retention": retention}))
                .await?
        }
        Err(_) => {
            let keep = fg_store::gc::retention(retention.as_deref())?;
            let (project, tables, catalog) = local_project(None, None).await?;
            tables.store().check_not_claimed().await?;
            let uri = tables.store().root.clone();
            drop(tables);
            let host = fg_coordinator::ProjectHost::open(
                &project,
                &uri,
                &project_cache(&project),
                catalog,
                None,
                fg_core::Budget::of_machine(),
            )
            .await?;
            let collected = host.gc(target.as_deref(), keep).await;
            host.close().await?;
            collected?.to_json()
        }
    };
    println!(
        "collected {} jobs ({} with their history), {} versions ({} bytes), {} cache entries, {} blobs, {} moved copies, {} exited workers",
        r["jobs_collected"],
        r["jobs_forgotten"],
        r["versions_removed"],
        r["bytes_removed"],
        r["cache_entries_removed"],
        r["blobs_removed"],
        r["copies_removed"],
        r["workers_removed"]
    );
    // plan gap: `Collected.columns_dropped` is a count now, so the names of dropped columns
    // that today's `fg gc` prints are not there; a list still prints as today.
    match &r["columns_dropped"] {
        Value::Array(cols) => {
            for c in cols {
                println!("dropped removed column {}", c.as_str().unwrap_or_default());
            }
        }
        Value::Number(n) if n.as_u64().is_some_and(|n| n > 0) => {
            println!("dropped {n} removed columns")
        }
        _ => {}
    }
    Ok(())
}

/// The ui backend of a local store or of a cluster, as `fg ui` and `fg graph` use it.
async fn backend(
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
) -> Result<Arc<dyn fg_ui::Backend>> {
    Ok(match cluster_of(&store, cluster) {
        None => {
            let (project, tables, catalog) = local_project(project, store).await?;
            Arc::new(fg_ui::Local::open(catalog, project, Arc::new(tables)).await?)
        }
        Some(address) => {
            let name = project_name(project)?;
            let coord = cluster_client(&address, Some(name.clone())).await?;
            let cache = project_cache(&name).join("blobs");
            Arc::new(fg_ui::Cluster::new(
                coord,
                Address::parse(&address)?,
                cluster_ca()?,
                name,
                cache,
            ))
        }
    })
}

/// `fg graph [JOB]`: the graph, and with JOB its status, error and per-op counters.
async fn cmd_graph(
    job: Option<String>,
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    rows: usize,
) -> Result<String> {
    let backend = backend(store, cluster, project).await?;
    let g = match &job {
        None => backend.graph(None, rows).await?,
        Some(j) => {
            let (g, p) = futures::join!(
                backend.graph(Some(j.as_str()), rows),
                backend.progress(j.clone())
            );
            let p = p.map_err(|e| match e {
                fg_core::Error::NotFound(_) => anyhow::anyhow!("no job {j} in this project"),
                e => e.into(),
            })?;
            let mut g = g?;
            for k in ["status", "error", "ops"] {
                g[k] = p[k].clone();
            }
            g
        }
    };
    Ok(serde_json::to_string_pretty(&g)? + "\n")
}

/// `fg wait JOB`: the job's status and error once it ends or `timeout` passes; exits 0
/// succeeded, 1 failed or cancelled, 2 queued or running, 3 partial.
async fn cmd_wait(
    job: String,
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    timeout: Option<f64>,
) -> Result<()> {
    if let Some(t) = timeout
        && (!t.is_finite() || t < 0.0)
    {
        bail!("--timeout must be a non-negative finite number of seconds");
    }
    let v = match cluster_of(&store, cluster) {
        Some(address) => {
            let s: Value = cluster_client(&address, project)
                .await?
                .call("wait", &json!({"job": job, "timeout": timeout}))
                .await?;
            json!({"job": job, "status": s["status"], "error": s["error"]})
        }
        None => {
            let (project, _, catalog) = local_project(project, store).await?;
            let deadline = timeout
                .map(|t| tokio::time::Instant::now() + std::time::Duration::from_secs_f64(t));
            loop {
                let j = catalog
                    .job(&project, &job)
                    .await?
                    .with_context(|| format!("no job {job} in this project"))?;
                if !matches!(j.status.as_str(), "queued" | "running")
                    || deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    break json!({"job": job, "status": j.status, "error": j.error});
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    };
    println!("{v}");
    match v["status"].as_str() {
        Some("succeeded") => Ok(()),
        Some("queued" | "running") => std::process::exit(2),
        Some("partial") => std::process::exit(3),
        _ => std::process::exit(1),
    }
}

/// `fg ui`: the page for a local store, or for the cluster's coordinator.
async fn cmd_ui(
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    port: u16,
    listen: std::net::IpAddr,
) -> Result<()> {
    let backend = backend(store, cluster, project).await?;
    let listener = tokio::net::TcpListener::bind((listen, port))
        .await
        .with_context(|| format!("cannot listen on {listen}:{port}: pick a port with --port"))?;
    let port = listener.local_addr()?.port();
    let token = fg_ui::token()?;
    let (reach, host) = match listen.is_loopback() {
        true => (fg_ui::Reach::Loopback, listen.to_string()),
        false if listen.is_unspecified() => (fg_ui::Reach::Network, machine_name()),
        false => (fg_ui::Reach::Network, listen.to_string()),
    };
    let host = match host.contains(':') {
        true => format!("[{host}]"),
        false => host,
    };
    println!("http://{host}:{port}/?t={token}");
    fg_ui::serve(listener, backend, token, reach).await?;
    Ok(())
}

/// `fg token create`: a client, node or owner token, written to the state directory.
fn cmd_token_create(
    org: Option<String>,
    node: bool,
    owner: bool,
    hosts: Option<String>,
    policy: Option<PathBuf>,
) -> Result<()> {
    use fg_store::auth::registry::{Grant, Registry, check_name};
    let hosts: Vec<String> = hosts
        .iter()
        .flat_map(|h| h.split(','))
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .map(str::to_string)
        .collect();
    if let Some(o) = &org {
        check_name("organization", o)?;
    }
    let grant = match (org, node) {
        (None, false) if owner => {
            if !hosts.is_empty() || policy.is_some() {
                bail!("--owner takes no other option");
            }
            Grant::Owner
        }
        _ if owner => bail!("--owner takes no other option"),
        (Some(org), false) => {
            if !hosts.is_empty() || policy.is_some() {
                bail!("--hosts and --policy are for node tokens (--node)");
            }
            Grant::Org { org }
        }
        (org, true) => {
            if hosts.is_empty() {
                bail!("a node token needs --hosts H (its host labels)");
            }
            let policy = policy
                .map(|p| fg_store::auth::policy::Policy::load(&p))
                .transpose()?;
            Grant::Node { org, hosts, policy }
        }
        (None, false) => bail!("fg token create needs --org O, --node --hosts H or --owner"),
    };
    println!("{}", Registry::at(&state_dir()).create_token(grant)?);
    Ok(())
}

/// `fg token revoke ID`.
fn cmd_token_revoke(id: String) -> Result<()> {
    Ok(fg_store::auth::registry::Registry::at(&state_dir()).revoke_token(&id)?)
}

/// `fg store set TARGET [...]`.
#[allow(clippy::too_many_arguments)]
async fn cmd_store_set(
    target: String,
    org: Option<String>,
    role: Option<String>,
    endpoint: Option<String>,
    region: Option<String>,
    access_key: Option<String>,
    secret_key_stdin: bool,
    allow_http: bool,
    default: bool,
) -> Result<()> {
    // Legacy org-only syntax: `fg store set ORG --role ARN`.
    if !target.contains("://") {
        let role = role.ok_or_else(|| {
            anyhow::anyhow!("fg store set {target} needs --role ARN (or pass a URI like s3://bucket)")
        })?;
        return Ok(fg_store::auth::registry::Registry::at(&state_dir())
            .set_store_role(&target, &role)?);
    }
    let read_secret = secret_key_stdin || access_key.is_some();
    let secret_access_key = if read_secret && role.is_none() {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        let trimmed = line.trim_end_matches(['\n', '\r']).to_string();
        (!trimmed.is_empty()).then_some(trimmed)
    } else {
        None
    };
    let input = fg_store::auth::stores::StoreInput {
        role,
        endpoint,
        region,
        access_key_id: access_key,
        secret_access_key,
        allow_http,
        is_default: default,
    };
    if let Ok(address) = std::env::var("FG_CLUSTER") {
        let _: Value = coordinator(&address, "client", String::new())
            .await?
            .call(
                "store_set",
                &json!({
                    "org": org,
                    "uri": target,
                    "input": input,
                }),
            )
            .await?;
        return Ok(());
    }
    let org = org.unwrap_or_else(|| fg_store::auth::registry::LOCAL_ORG.to_string());
    fg_store::auth::stores::StoreRegistry::at(&state_dir()).set(&org, &target, input)?;
    Ok(())
}

/// `fg store ls [--org ORG]`.
async fn cmd_store_ls(org: Option<String>) -> Result<()> {
    let entries: Vec<fg_store::auth::stores::StoreSummary> =
        if let Ok(address) = std::env::var("FG_CLUSTER") {
            let v: Value = coordinator(&address, "client", String::new())
                .await?
                .call("store_list", &json!({"org": org}))
                .await?;
            serde_json::from_value(v)?
        } else {
            fg_store::auth::stores::StoreRegistry::at(&state_dir()).list(org.as_deref())?
        };
    println!("{}", serde_json::to_string_pretty(&entries)?);
    Ok(())
}

/// `fg store unset TARGET [--org ORG]`.
async fn cmd_store_unset(target: String, org: Option<String>) -> Result<()> {
    if !target.contains("://") {
        let projects = fg_coordinator::known_stores(&state_dir())?;
        return Ok(fg_store::auth::registry::Registry::at(&state_dir())
            .unset_store(&target, &projects)?);
    }
    if let Ok(address) = std::env::var("FG_CLUSTER") {
        let _: Value = coordinator(&address, "client", String::new())
            .await?
            .call("store_unset", &json!({"org": org, "uri": target}))
            .await?;
        return Ok(());
    }
    let org = org.unwrap_or_else(|| fg_store::auth::registry::LOCAL_ORG.to_string());
    let projects = fg_coordinator::known_stores(&state_dir())?;
    fg_store::auth::stores::StoreRegistry::at(&state_dir()).unset(&org, &target, &projects)?;
    Ok(())
}

/// `fg share P.T --to O [--revoke]`.
async fn cmd_share(table: String, to: String, revoke: bool) -> Result<()> {
    let (project, table) = table
        .rsplit_once('.')
        .context("fg share P.T: name the project and its table")?;
    let address = std::env::var("FG_CLUSTER").context("fg share needs FG_CLUSTER")?;
    let _: Value = cluster_client(&address, Some(project.to_string()))
        .await?
        .call(
            "share",
            &json!({"table": table, "to": to, "revoke": revoke}),
        )
        .await?;
    Ok(())
}

/// `fg update VERSION`: prints `{"version", "coordinator"}`.
async fn cmd_update(version: String) -> Result<()> {
    let cluster =
        std::env::var("FG_CLUSTER").context("set FG_CLUSTER to the coordinator, fg://host:port")?;
    let v: Value = coordinator(&cluster, "client", String::new())
        .await?
        .call("update", &json!({"version": version}))
        .await?;
    println!("{v}");
    Ok(())
}
