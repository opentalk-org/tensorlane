//! The fg CLI: `fg server`, `fg node`, and the client commands of `rpc::TABLE` (cli.rs).

mod cli;
mod projects;

use clap::{Arg, ArgAction, ArgMatches, Command};
use fg_embed::{Client, Config, Embed};
use fg_link::{Listener, Tls};
use fg_model::{Error, Result};
use std::io::Read;
use std::path::PathBuf;

/// Client and node ports of `fg server`; `FG_LISTEN=<host>:0` binds both to free ports (tests).
const LISTEN: &str = "0.0.0.0:7700";

fn root() -> Command {
    let server = Command::new("server")
        .about("Run the coordinator")
        .arg(Arg::new("store").long("store").env("FG_STORE").required(true))
        .arg(Arg::new("force-takeover").long("force-takeover").action(ArgAction::SetTrue))
        .arg(Arg::new("snapshot-interval").long("snapshot-interval").default_value("60s"));
    let node = Command::new("node")
        .about("Run a node")
        .arg(Arg::new("connect").long("connect").env("FG_CLUSTER"))
        .arg(Arg::new("runtime").long("runtime"))
        .arg(Arg::new("policy").long("policy"))
        .arg(Arg::new("memory").long("memory"))
        .arg(Arg::new("check").long("check").action(ArgAction::SetTrue));
    let fg = Command::new("fg").version(env!("CARGO_PKG_VERSION")).subcommand_required(true);
    cli::commands(fg.subcommand(server).subcommand(node))
}

fn main() {
    let m = root().get_matches();
    let rt = tokio::runtime::Runtime::new().expect("a tokio runtime");
    let code = match rt.block_on(run(&m)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("fg: {e}");
            1
        }
    };
    std::process::exit(code);
}

async fn run(m: &ArgMatches) -> Result<i32> {
    match m.subcommand() {
        Some(("server", s)) => server(s).await.map(|()| 0),
        Some(("node", n)) if n.get_flag("check") => {
            let missing = fg_node::check();
            missing.iter().for_each(|d| println!("missing: {d}"));
            Ok(i32::from(!missing.is_empty()))
        }
        Some(("node", n)) => node(n).await.map(|()| 0),
        _ => client(m).await,
    }
}

/// One client command: its request, the reply printed, and the answer rows.
async fn client(m: &ArgMatches) -> Result<i32> {
    let (variant, leaf) = cli::variant(m).ok_or_else(|| Error::Invalid("unknown command".into()))?;
    let rpc = cli::rpc(variant, leaf)?;
    let format = cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let mut body = vec![];
    if cli::reads_stdin(variant, leaf) {
        let mut secret = String::new();
        std::io::stdin().read_to_string(&mut secret).map_err(|e| Error::Invalid(format!("stdin: {e}")))?;
        body.push(secret_batch(secret.trim_end_matches('\n')));
    }
    let cluster_wide = variant.starts_with("Token") || variant.starts_with("Store");
    let (reply, rows) = connect(leaf, cluster_wide).await?.rpc(rpc.clone(), body).await?;
    let (text, code) = cli::print(&rpc, &reply);
    if !text.is_empty() {
        println!("{text}");
    }
    let text = cli::rows(format, &rows)?;
    if !text.is_empty() {
        println!("{text}");
    }
    Ok(code)
}

/// The client of `--cluster`, or of the local store of `--project` (`--store`, or
/// `~/.fieldgraph/<project>`).
async fn connect(m: &ArgMatches, cluster_wide: bool) -> Result<Conn> {
    let s = |n: &str| m.get_one::<String>(n).cloned();
    if let Some(cluster) = s("cluster") {
        // Tokens and stores are the cluster's; the rest belongs to a project.
        let project = s("project").filter(|_| !cluster_wide);
        return Ok(Conn::Cluster(Client::new(fg_embed::dial_cluster(&cluster, project.as_deref()).await?)));
    }
    let project = s("project").ok_or_else(|| Error::Invalid("--project or FG_PROJECT is required".into()))?;
    let store = s("store").unwrap_or_else(|| home().join(".fieldgraph").join(&project).display().to_string());
    let local = Embed::open(Config::at(&store).await?).await?;
    local.rpc(fg_model::rpc::Rpc::Open { project, store: Some(store) }, vec![]).await?;
    Ok(Conn::Local(local))
}

enum Conn {
    Local(Embed),
    Cluster(Client),
}

impl std::ops::Deref for Conn {
    type Target = Client;

    fn deref(&self) -> &Client {
        match self {
            Conn::Local(e) => e,
            Conn::Cluster(c) => c,
        }
    }
}

/// `fg server`: the coordinator of `--store`, serving clients and nodes over TCP+TLS with a CA
/// it keeps in `~/.fieldgraph/server`. A fresh host restores the catalog's latest snapshot; the
/// server holds the store lease while it runs and snapshots the catalog as it starts, then
/// every `--snapshot-interval` off the commit path, and on a clean stop (SIGTERM, Ctrl-C).
async fn server(m: &ArgMatches) -> Result<()> {
    let store = m.get_one::<String>("store").expect("required");
    let every = interval(m.get_one::<String>("snapshot-interval").expect("defaulted"))?;
    let mut config = Config::at(store).await?;
    let tls = server_tls()?;
    let listen = std::env::var("FG_LISTEN").unwrap_or_else(|_| LISTEN.into());
    let (host, port) =
        listen.rsplit_once(':').ok_or_else(|| Error::Invalid(format!("FG_LISTEN {listen}")))?;
    let port: u16 = port.parse().map_err(|_| Error::Invalid(format!("FG_LISTEN {listen}")))?;
    let clients = Listener::bind_tcp(&listen, tls.clone()).await?;
    let nodes = Listener::bind_tcp(&format!("{host}:{}", if port == 0 { 0 } else { port + 1 }), tls).await?;
    let force = m.get_flag("force-takeover");
    if force {
        eprintln!("fg server: WARNING: --force-takeover takes the store from its coordinator, which stops");
    }
    let id = coordinator_id()?;
    let holder = fg_store::lease::Holder { id, addr: clients.addr(), clock: fg_store::lease::wall() };
    // Nothing touches the store or the catalog before the lease is held.
    let lease = std::sync::Arc::new(fg_store::lease::acquire(&config.store, holder, force).await?);
    config.catalog = fg_store::snapshot::recover(config.catalog, &config.store).await?;
    let (cat, owned) = (config.catalog.clone(), config.store.clone());
    // Nodes beat at least once per commit interval, so a short test interval also shortens leases.
    let beat = config.commit_interval.min(std::time::Duration::from_secs(5));
    let c_config = fg_coordinator::Config {
        commit_interval: config.commit_interval,
        window: 64 << 20,
        beat,
        lease_ttl: beat * 3,
    };
    let c = fg_coordinator::Coordinator::open(config.store, config.catalog, c_config.clone()).await?;
    let projects = projects::Projects::new(store, c_config, c);
    let (every_project, last) = (projects.clone(), projects.clone());
    let all = move |p: std::sync::Arc<projects::Projects>| {
        let (cat, owned) = (cat.clone(), owned.clone());
        async move { [p.configs().await, vec![(cat, owned)]].concat() }
    };
    let (all_now, all_last) = (all.clone(), all);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            snapshots(all_now(every_project.clone()).await).await;
        }
    });
    eprintln!("fg server: clients on {}, nodes on {}", clients.addr(), nodes.addr());
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|e| Error::Failed(format!("SIGTERM handler: {e}")))?;
    tokio::select! {
        served = projects.serve(clients, nodes) => served?,
        lost = lease.clone().heartbeat() => return Err(lost),
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    // A clean stop: one last snapshot of every catalog, then the lease goes.
    snapshots(all_last(last).await).await;
    if let Ok(lease) = std::sync::Arc::try_unwrap(lease) {
        lease.release().await?;
    }
    Ok(())
}

/// Snapshots each catalog of `all` (failures are printed: the next tick tries again).
async fn snapshots(all: Vec<(fg_store::catalog::Catalog, fg_store::objstore::Store)>) {
    for (cat, owned) in all {
        let seq = cat.reserve("snapshots", 1).await.map(|r| r.start);
        if let Err(e) = async { fg_store::snapshot::snapshot(&cat, &owned, seq?).await }.await {
            eprintln!("fg server: snapshot failed: {e}");
        }
    }
}

/// This host's coordinator id, made once and kept next to the CA, so a restarted server
/// re-takes its own live lease.
fn coordinator_id() -> Result<String> {
    let path = home().join(".fieldgraph").join("server").join("coordinator-id");
    let io = |e: std::io::Error| Error::Failed(format!("{}: {e}", path.display()));
    if !path.exists() {
        let now = std::time::SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970").as_nanos();
        std::fs::create_dir_all(path.parent().expect("a parent")).map_err(io)?;
        std::fs::write(&path, format!("{now:x}-{:x}", std::process::id())).map_err(io)?;
    }
    std::fs::read_to_string(&path).map_err(io)
}

/// `500ms`, `30s`, `5m` or `1h`.
fn interval(text: &str) -> Result<std::time::Duration> {
    let bad = || Error::Invalid(format!("--snapshot-interval {text}: give a number with ms, s, m or h"));
    let split = text.find(|c: char| !c.is_ascii_digit()).ok_or_else(bad)?;
    let n: u64 = text[..split].parse().map_err(|_| bad())?;
    let unit =
        [("ms", 1), ("s", 1000), ("m", 60_000), ("h", 3_600_000)].into_iter().find(|u| u.0 == &text[split..]);
    Ok(std::time::Duration::from_millis(n * unit.ok_or_else(bad)?.1))
}

/// `fg node`: serves the projects of the cluster at `--connect`, reading their data under
/// `FG_STORE`.
async fn node(m: &ArgMatches) -> Result<()> {
    let addr =
        m.get_one::<String>("connect").ok_or_else(|| Error::Invalid("--connect is required".into()))?;
    let store =
        std::env::var("FG_STORE").map_err(|_| Error::Invalid("FG_STORE names the node's store".into()))?;
    let dir = home().join(".cache").join("fieldgraph").join("node");
    let policy = match m.get_one::<String>("policy") {
        Some(f) => {
            Some(std::fs::read_to_string(f).map_err(|e| Error::Invalid(format!("--policy {f}: {e}")))?)
        }
        None => None,
    };
    fg_node::Guard::node(policy.as_deref())?; // a bad policy fails before the node joins
    projects::node(addr, &store, dir, policy).await
}

fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_default())
}

/// The server's certificate, signed by its CA; both are made once and kept.
fn server_tls() -> Result<Tls> {
    let dir = home().join(".fieldgraph").join("server");
    let io = |e: std::io::Error| Error::Failed(format!("{}: {e}", dir.display()));
    let bad = |e: rcgen::Error| Error::Failed(format!("certificates: {e}"));
    let (ca_pem, cert_pem, key_pem) = (dir.join("ca.pem"), dir.join("cert.pem"), dir.join("key.pem"));
    if !cert_pem.exists() {
        std::fs::create_dir_all(&dir).map_err(io)?;
        let mut ca = rcgen::CertificateParams::new(vec![]).map_err(bad)?;
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca =
            rcgen::CertifiedIssuer::self_signed(ca, rcgen::KeyPair::generate().map_err(bad)?).map_err(bad)?;
        let host = std::env::var("FG_HOST").unwrap_or_else(|_| "localhost".into());
        let params = rcgen::CertificateParams::new(vec![host, "127.0.0.1".into()]).map_err(bad)?;
        let key = rcgen::KeyPair::generate().map_err(bad)?;
        let cert = params.signed_by(&key, &ca).map_err(bad)?;
        std::fs::write(&ca_pem, ca.pem()).map_err(io)?;
        std::fs::write(&cert_pem, cert.pem()).map_err(io)?;
        std::fs::write(&key_pem, key.serialize_pem()).map_err(io)?;
    }
    let read = |p: &PathBuf| std::fs::read(p).map_err(io);
    let (ca, cert, key) = (read(&ca_pem)?, read(&cert_pem)?, read(&key_pem)?);
    Ok(Tls { ca, cert, key, stripes: 4, remote: true, token: None })
}

/// A secret read from stdin, as the one-row body of its request.
fn secret_batch(secret: &str) -> fg_embed::RecordBatch {
    fg_embed::secret(secret)
}
