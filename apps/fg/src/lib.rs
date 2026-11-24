//! The `fg` CLI: dispatch over the features. It holds no feature logic. The `fg` binary
//! and the `fg` script of the Python package (`fieldgraph._native.cli`) both run [`main`].

#![recursion_limit = "256"]

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use fg_store::Store;
use fg_store::catalog::Catalog;
use fg_store::sql::{Params, Snapshot, SqlEngine};
use fg_store::tables::Tables;
use futures::TryStreamExt;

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
    /// Print the project's pipeline as a box diagram in a markdown ```text fence: the
    /// definitions its jobs were submitted with, or with JOB what that job ran and its
    /// per-op done/cached counts. The store, cluster and project default to `FG_STORE`,
    /// `FG_CLUSTER` and `FG_PROJECT`, as for `fg sql`.
    Diagram {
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
        /// Print the boxes, edges and sample rows as JSON; with JOB also its `status`,
        /// `error` and per-op counters (`ops`: rows_in, done, cached, failed).
        #[arg(long)]
        json: bool,
    },
    /// Wait until JOB ends, then print `{"job", "status", "error"}` as JSON. Exits 0 when it
    /// succeeded, 1 when it failed or was cancelled, 2 when it still runs after `--timeout`
    /// seconds, 3 when it ended partial (some rows failed: `fg.errors`). The store, cluster
    /// and project default as for `fg diagram`.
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
    /// Serve the graph `fg diagram` draws as a page, with live counters, estimated rows/s
    /// and cache hits per op, and what the store holds. It prints the page's URL with a
    /// token every request needs. The store, cluster and project default as for
    /// `fg diagram`.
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
    /// The organization's store becomes the bucket its first client names
    /// (`fg.project(P, store="s3://...", cluster=...)`), each project at
    /// `<bucket>/<project>`, opened with short-lived credentials of `--role`, assumed with
    /// the coordinator's own AWS credentials.
    Set {
        org: String,
        #[arg(long)]
        role: String,
    },
    /// Stop using organization ORG's client-owned store: its projects go back to the
    /// cluster's store. Their data stays in the bucket.
    Unset { org: String },
}

/// The project: `project`, else `FG_PROJECT`.
fn project_name(project: Option<String>) -> Result<String> {
    project
        .or_else(|| std::env::var("FG_PROJECT").ok())
        .context("set FG_PROJECT to the project name")
}

/// A local project (`project`, else `FG_PROJECT`) in `store`, else `FG_STORE`, else
/// `~/.fieldgraph/<project>`; its catalog at `FG_CATALOG`, else SQLite in the store.
/// Tables kept in other stores (`store=` a URI) are placed from the catalog.
async fn local_project(
    project: Option<String>,
    store: Option<String>,
) -> Result<(Tables, Catalog)> {
    let project = project_name(project)?;
    let store = match store.or_else(|| std::env::var("FG_STORE").ok()) {
        Some(s) => s,
        None => format!(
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
        .context("a remote store is reached through its cluster: set FG_CLUSTER")?
        .to_path_buf();
    let url = std::env::var("FG_CATALOG")
        .unwrap_or_else(|_| format!("sqlite://{}", dir.join("_catalog.sqlite").display()));
    let catalog = Catalog::open(&url, &project, store.uri()).await?;
    let tables = Tables::new(store);
    tables.load_placement(&catalog).await?;
    Ok((tables, catalog))
}

/// The coordinator's state directory (CA, tokens): `FG_STATE_DIR`.
fn state_dir() -> PathBuf {
    PathBuf::from(env_or(
        "FG_STATE_DIR",
        home().join(".fieldgraph/server").display().to_string(),
    ))
}

/// A client connection to the cluster at `address`, for `project` (else `FG_PROJECT`).
async fn cluster_client(
    address: &str,
    project: Option<String>,
) -> Result<Arc<fg_protocol::transport::Peer>> {
    coordinator(address, "client", project_name(project)?).await
}

/// A connection to the coordinator at `address` in `role`, with `FG_TOKEN` (else the
/// token in `~/.fieldgraph/credentials`).
async fn coordinator(
    address: &str,
    role: &str,
    project: String,
) -> Result<Arc<fg_protocol::transport::Peer>> {
    let token = std::env::var("FG_TOKEN").ok().or_else(|| {
        let creds = std::fs::read(home().join(".fieldgraph/credentials")).ok()?;
        let v: serde_json::Value = serde_json::from_slice(&creds).ok()?;
        v["token"].as_str().map(str::to_string)
    });
    let hello = fg_protocol::Message::Hello {
        process: std::process::id().to_string(),
        role: role.into(),
        project,
        worker: None,
        ops: vec![],
        language: "rust".into(),
        resources: fg_protocol::Resources::default(),
        transports: vec![],
        host: fg_protocol::transport::tls::hostname().unwrap_or_default(),
        labels: vec![],
        listen: None,
        token,
        code: Default::default(),
    };
    let tls = fg_protocol::transport::tls::client_config(&cluster_ca()?, None)?;
    let (conn, h) = fg_protocol::transport::dial(
        &fg_protocol::transport::Address::parse(address)?,
        hello,
        Some(tls),
    )
    .await?;
    Ok(fg_protocol::transport::Peer::start(conn, h).0)
}

/// Result batches of `fg sql`: from the local store, or streamed from the cluster.
async fn query(sql: &str) -> Result<Vec<arrow::array::RecordBatch>> {
    let Ok(address) = std::env::var("FG_CLUSTER") else {
        let (tables, catalog) = local_project(None, None).await?;
        let engine = SqlEngine::new(Arc::new(tables), catalog, fg_core::Budget::of_machine());
        let stream = engine
            .query(sql, &Params::None, &Snapshot::default())
            .await?;
        return Ok(stream.try_collect().await?);
    };
    let coord = cluster_client(&address, None).await?;
    // Queries of catalog-backed system tables only are the coordinator's to answer.
    if fg_store::sql::table_data(sql).is_ok_and(|d| d.is_empty()) {
        let f = coord
            .call_frame(
                "sql",
                serde_json::json!({"query": sql, "params": null}),
                None,
            )
            .await?;
        return Ok(f.body.into_iter().collect());
    }
    let addr = fg_protocol::transport::Address::parse(&address)?;
    let peer =
        fg_protocol::transport::data_peer(&coord, &addr, &cluster_ca()?, &project_name(None)?)
            .await?;
    let msg = fg_protocol::Message::Request {
        seq: peer.seq(),
        method: "sql".into(),
        args: serde_json::json!({"query": sql, "params": null}),
    };
    let mut replies = peer.request_stream(fg_protocol::Frame::new(msg)).await?;
    let mut out = Vec::new();
    loop {
        let f = replies.next().await?;
        if let fg_protocol::Message::SqlRows { end: true, .. } = f.message {
            return Ok(out);
        }
        out.extend(f.body);
    }
}

/// `--cluster`, else `FG_CLUSTER` unless `--store` names a local store.
fn cluster_of(store: &Option<String>, cluster: Option<String>) -> Option<String> {
    match store {
        Some(_) => None,
        None => cluster.or_else(|| std::env::var("FG_CLUSTER").ok()),
    }
}

/// `fg diagram`: drawn from the local store, or by the cluster's coordinator; with `json`,
/// the graph it draws.
async fn diagram(
    job: Option<String>,
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    rows: usize,
    json: bool,
) -> Result<String> {
    let Some(address) = cluster_of(&store, cluster) else {
        let (tables, catalog) = local_project(project, store).await?;
        let engine = SqlEngine::new(
            Arc::new(tables),
            catalog.clone(),
            fg_core::Budget::of_machine(),
        );
        if json {
            let mut g = fg_coordinator::graph(&catalog, &engine, job.as_deref(), rows).await?;
            if let Some(j) = &job {
                let row = catalog
                    .job(j)
                    .await?
                    .with_context(|| format!("no job {j} in this project"))?;
                let ops = catalog
                    .job_progress(j)
                    .await?
                    .unwrap_or_else(|| "{}".into());
                g["status"] = row.status.into();
                g["error"] = row.error.into();
                g["ops"] = serde_json::from_str(&ops)?;
            }
            return Ok(serde_json::to_string_pretty(&g)? + "\n");
        }
        return Ok(fg_coordinator::diagram(&catalog, &engine, job.as_deref(), rows, None).await?);
    };
    let coord = cluster_client(&address, project).await?;
    let args = serde_json::json!({"job": job, "rows": rows});
    if json {
        let mut g = coord.call("graph", args).await?;
        if let Some(j) = &job {
            let s = coord.call("status", serde_json::json!({"job": j})).await?;
            let ops = coord
                .call("progress", serde_json::json!({"job": j}))
                .await?;
            g["status"] = s[0].clone();
            g["error"] = s[1].clone();
            g["ops"] = serde_json::from_str(ops.as_str().unwrap_or("{}"))?;
        }
        return Ok(serde_json::to_string_pretty(&g)? + "\n");
    }
    let v = coord.call("diagram", args).await?;
    v.as_str()
        .map(str::to_string)
        .context("the coordinator sent no diagram")
}

/// `fg wait`: the job's status and error once it ends or `timeout` passes.
async fn wait(
    job: &str,
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    timeout: Option<f64>,
) -> Result<serde_json::Value> {
    if let Some(address) = cluster_of(&store, cluster) {
        let coord = cluster_client(&address, project).await?;
        coord
            .call("wait", serde_json::json!({"job": job, "timeout": timeout}))
            .await?;
        let s = coord
            .call("status", serde_json::json!({"job": job}))
            .await?;
        return Ok(serde_json::json!({"job": job, "status": s[0], "error": s[1]}));
    }
    let (_, catalog) = local_project(project, store).await?;
    let deadline =
        timeout.map(|t| tokio::time::Instant::now() + std::time::Duration::from_secs_f64(t));
    loop {
        let j = catalog
            .job(job)
            .await?
            .with_context(|| format!("no job {job} in this project"))?;
        if !matches!(j.status.as_str(), "queued" | "running")
            || deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
        {
            return Ok(serde_json::json!({"job": job, "status": j.status, "error": j.error}));
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

/// `fg ui`: the page for a local store, or for the cluster's coordinator.
async fn ui(
    store: Option<String>,
    cluster: Option<String>,
    project: Option<String>,
    port: u16,
    listen: std::net::IpAddr,
) -> Result<()> {
    let backend: Arc<dyn fg_ui::Backend> = match cluster_of(&store, cluster) {
        None => {
            let (tables, catalog) = local_project(project, store).await?;
            let tables = Arc::new(tables);
            let engine = SqlEngine::new(
                tables.clone(),
                catalog.clone(),
                fg_core::Budget::of_machine(),
            );
            Arc::new(fg_ui::Local::new(catalog, tables, Arc::new(engine)))
        }
        Some(address) => {
            let name = project_name(project)?;
            let coord = cluster_client(&address, Some(name.clone())).await?;
            let addr = fg_protocol::transport::Address::parse(&address)?;
            Arc::new(fg_ui::Cluster::new(coord, addr, cluster_ca()?, name))
        }
    };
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

/// `fg server`: the coordinator. `FG_LISTEN` (default `0.0.0.0:7333`) is where clients and
/// nodes connect, `FG_CATALOG` a Postgres URL (default: SQLite in each project's store),
/// `FG_STATE_DIR` holds the cluster's certificate authority and the catalogs and disk caches of
/// projects in client-owned stores (`projects/<project>/`).
async fn server(store: Option<String>) -> Result<()> {
    let store = store.unwrap_or_else(|| home().join(".fieldgraph/cluster").display().to_string());
    let state = state_dir();
    let server = fg_coordinator::Server::new(fg_coordinator::ServerOptions {
        store_root: store.clone(),
        catalog: std::env::var("FG_CATALOG").ok(),
        listen: env_or("FG_LISTEN", "0.0.0.0:7333"),
        state_dir: state.clone(),
        cache_dir: state.join("projects"),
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

/// This machine's CPUs and GPUs, and the node's memory limit.
fn machine_resources(memory_bytes: u64) -> fg_protocol::Resources {
    let cpu = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
    let gpu_memory = fg_core::machine_gpus();
    fg_protocol::Resources {
        cpu,
        gpu: gpu_memory.len() as f64,
        memory_bytes,
        gpu_memory,
    }
}

/// `fg node`: the node runtime of this machine. `FG_HOST_ID` (default: the host name) and
/// `FG_HOST_LABELS` (comma-separated) identify it; `FG_NODE_LISTEN` (default `0.0.0.0:0`)
/// is its data port; `FG_PYTHON` the Python with `fieldgraph` installed.
async fn node(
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
        .map(|p| fg_store::auth::Policy::load(&p))
        .transpose()?;
    let connect = connect.context("fg node needs --connect fg://host:port")?;
    let mode = fg_node::Mode::parse(runtime.as_deref().unwrap_or("process"))?;
    let host = env_or(
        "FG_HOST_ID",
        fg_protocol::transport::tls::hostname().unwrap_or_default(),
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
    fg_node::NodeHost::run(
        fg_node::NodeOptions {
            coordinator: fg_protocol::transport::Address::parse(&connect)?,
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
        |line| println!("{line}"),
    )
    .await?;
    Ok(())
}

/// `fg worker start --connect fg://host:port NAME`: one worker process of `NAME` for the project
/// `FG_PROJECT`, started by hand. It adds a process to that worker on the node runtime it
/// connects to (the runtime's own `count` processes keep running). `fg://host:port` is the
/// node's data port, on this machine or another: the worker presents a certificate the
/// coordinator `FG_CLUSTER` issues once to its node token `FG_TOKEN` (mutual TLS, with
/// the cluster CA `FG_CA`). `unix:///…/node.sock` is the node's socket on this machine.
async fn worker(name: String, connect: String) -> Result<()> {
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
        fg_protocol::transport::Address::parse(&connect)?;
        let cluster = std::env::var("FG_CLUSTER")
            .context("set FG_CLUSTER to the coordinator, which issues the worker's certificate")?;
        let mut identity = coordinator(&cluster, "worker", project)
            .await?
            .call("worker_cert", serde_json::json!({"worker": name}))
            .await?;
        identity["ca"] = cluster_ca()?.into();
        cmd.env("FG_NODE_ADDRESS", &connect)
            .env("FG_WORKER_IDENTITY", identity.to_string());
    }
    let err = std::os::unix::process::CommandExt::exec(&mut cmd);
    bail!("starting {python}: {err}")
}

/// Run `fg` with `args` (the program name first). Restarts the process first when the
/// memory settings, or the thread stack a static TLS reserve needs, are unset.
pub fn main(args: Vec<std::ffi::OsString>) -> Result<()> {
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

async fn run(args: Vec<std::ffi::OsString>) -> Result<()> {
    fg_core::init_logging();
    match Cli::parse_from(args).command {
        Command::Sql { query: sql } => {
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
        }
        Command::Ui {
            store,
            cluster,
            project,
            port,
            listen,
        } => ui(store, cluster, project, port, listen).await?,
        Command::Diagram {
            job,
            store,
            cluster,
            project,
            rows,
            json,
        } => print!(
            "{}",
            diagram(job, store, cluster, project, rows, json).await?
        ),
        Command::Wait {
            job,
            store,
            cluster,
            project,
            timeout,
        } => {
            let v = wait(&job, store, cluster, project, timeout).await?;
            println!("{v}");
            match v["status"].as_str() {
                Some("succeeded") => {}
                Some("queued" | "running") => std::process::exit(2),
                Some("partial") => std::process::exit(3),
                _ => std::process::exit(1),
            }
        }
        Command::Gc { target } => {
            let retention = std::env::var("FG_RETENTION").ok();
            let r = match std::env::var("FG_CLUSTER") {
                Ok(address) => {
                    cluster_client(&address, None)
                        .await?
                        .call(
                            "gc",
                            serde_json::json!({"retention": retention, "target": target}),
                        )
                        .await?
                }
                Err(_) => {
                    let (tables, catalog) = local_project(None, None).await?;
                    tables.store().check_not_claimed().await?;
                    let retention = fg_store::cache::retention(retention.as_deref())?;
                    let now_for = match &target {
                        Some(t) => fg_store::cache::targets(&tables, &catalog, t).await?,
                        None => Default::default(),
                    };
                    fg_store::cache::collect(&tables, &catalog, retention, &now_for)
                        .await?
                        .to_json()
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
            for c in r["columns_dropped"].as_array().into_iter().flatten() {
                println!("dropped removed column {}", c.as_str().unwrap_or_default());
            }
        }
        Command::Secret {
            action: SecretAction::Set { name },
        } => {
            let mut value = String::new();
            std::io::stdin().read_line(&mut value)?;
            let value = value.trim_end_matches(['\n', '\r']);
            match std::env::var("FG_CLUSTER") {
                Ok(address) => {
                    cluster_client(&address, None)
                        .await?
                        .call(
                            "set_secret",
                            serde_json::json!({"name": name, "value": value}),
                        )
                        .await?;
                }
                Err(_) => {
                    let (_, catalog) = local_project(None, None).await?;
                    fg_coordinator::secrets::SecretStore::open(catalog)?
                        .set(&name, value)
                        .await?;
                }
            }
        }
        Command::Secret {
            action: SecretAction::Rm { name },
        } => match std::env::var("FG_CLUSTER") {
            Ok(address) => {
                cluster_client(&address, None)
                    .await?
                    .call("remove_secret", serde_json::json!({"name": name}))
                    .await?;
            }
            Err(_) => {
                let (_, catalog) = local_project(None, None).await?;
                fg_coordinator::secrets::SecretStore::open(catalog)?
                    .remove(&name)
                    .await?;
            }
        },
        Command::Project {
            action: ProjectAction::Rm { project },
        } => match std::env::var("FG_CLUSTER") {
            Ok(address) => {
                cluster_client(&address, Some(project))
                    .await?
                    .call("remove_project", serde_json::json!({}))
                    .await?;
            }
            Err(_) => {
                let (tables, catalog) = local_project(Some(project.clone()), None).await?;
                fg_store::cache::remove_project(&tables, &catalog, &project).await?;
                let cache = PathBuf::from(std::env::var("HOME").unwrap_or_default())
                    .join(".cache/fieldgraph")
                    .join(&project);
                match std::fs::remove_dir_all(&cache) {
                    Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e)?,
                    _ => {}
                }
            }
        },
        Command::Token {
            action: TokenAction::Revoke { id },
        } => fg_store::auth::Registry::at(&state_dir()).revoke_token(&id)?,
        Command::Store {
            action: StoreAction::Unset { org },
        } => fg_store::auth::Registry::at(&state_dir())
            .unset_store(&org, &fg_coordinator::known_stores(&state_dir())?)?,
        Command::Share { table, to, revoke } => {
            let (project, table) = table
                .rsplit_once('.')
                .context("fg share P.T: name the project and its table")?;
            let address = std::env::var("FG_CLUSTER").context("fg share needs FG_CLUSTER")?;
            cluster_client(&address, Some(project.to_string()))
                .await?
                .call(
                    "share",
                    serde_json::json!({"table": table, "to": to, "revoke": revoke}),
                )
                .await?;
        }
        Command::Server { store } => server(store).await?,
        Command::Node { check: true, .. } => {
            let python = PathBuf::from(env_or("FG_PYTHON", "python3"));
            let missing = fg_node::check::missing(&python, fg_core::machine_gpus().len());
            for m in &missing {
                println!("missing: {m}");
            }
            if !missing.is_empty() {
                std::process::exit(1);
            }
            println!("fg node --check: nothing missing");
        }
        Command::Node {
            connect,
            runtime,
            policy,
            memory,
            check: false,
        } => node(connect, runtime, policy, memory).await?,
        Command::Worker {
            action: WorkerAction::Start { name, connect },
        } => worker(name, connect).await?,
        Command::Worker {
            action: WorkerAction::Stop { name },
        } => {
            let address = std::env::var("FG_CLUSTER").context("fg worker stop needs FG_CLUSTER")?;
            let stopped = cluster_client(&address, None)
                .await?
                .call("stop_worker", serde_json::json!({"worker": name}))
                .await?;
            println!("stopped {stopped} processes of worker {name}");
        }
        Command::Token {
            action:
                TokenAction::Create {
                    org,
                    node,
                    owner,
                    hosts,
                    policy,
                },
        } => {
            let hosts: Vec<String> = hosts
                .iter()
                .flat_map(|h| h.split(','))
                .map(str::trim)
                .filter(|h| !h.is_empty())
                .map(str::to_string)
                .collect();
            if let Some(o) = &org {
                fg_store::auth::check_name("organization", o)?;
            }
            let grant = match (org, node) {
                (None, false) if owner => {
                    if !hosts.is_empty() || policy.is_some() {
                        bail!("--owner takes no other option");
                    }
                    fg_store::auth::Grant::Owner
                }
                _ if owner => bail!("--owner takes no other option"),
                (Some(org), false) => {
                    if !hosts.is_empty() || policy.is_some() {
                        bail!("--hosts and --policy are for node tokens (--node)");
                    }
                    fg_store::auth::Grant::Org { org }
                }
                (org, true) => {
                    if hosts.is_empty() {
                        bail!("a node token needs --hosts H (its host labels)");
                    }
                    fg_store::auth::Grant::Node {
                        org,
                        hosts,
                        policy: policy
                            .map(|p| fg_store::auth::Policy::load(&p))
                            .transpose()?,
                    }
                }
                (None, false) => {
                    bail!("fg token create needs --org O, --node --hosts H or --owner")
                }
            };
            println!(
                "{}",
                fg_store::auth::Registry::at(&state_dir()).create_token(grant)?
            );
        }
        Command::Store {
            action: StoreAction::Set { org, role },
        } => fg_store::auth::Registry::at(&state_dir()).set_store_role(&org, &role)?,
        Command::Update { version } => {
            let cluster = std::env::var("FG_CLUSTER")
                .context("set FG_CLUSTER to the coordinator, fg://host:port")?;
            let v = coordinator(&cluster, "client", String::new())
                .await?
                .call("update", serde_json::json!({"version": version}))
                .await?;
            println!("{v}");
        }
    }
    Ok(())
}
