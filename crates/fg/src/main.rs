//! The fg CLI: `fg server`, `fg node`, and the client commands of `rpc::TABLE` (cli.rs).

mod cli;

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
        .arg(Arg::new("store").long("store").env("FG_STORE").required(true));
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
    let (reply, rows) = connect(leaf).await?.rpc(rpc.clone(), body).await?;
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
async fn connect(m: &ArgMatches) -> Result<Conn> {
    let s = |n: &str| m.get_one::<String>(n).cloned();
    if let Some(cluster) = s("cluster") {
        return Ok(Conn::Cluster(Client::new(fg_embed::dial_cluster(&cluster).await?)));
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
/// it keeps in `~/.fieldgraph/server`.
async fn server(m: &ArgMatches) -> Result<()> {
    let store = m.get_one::<String>("store").expect("required");
    let config = Config::at(store).await?;
    let tls = server_tls()?;
    // Nodes beat at least once per commit interval, so a short test interval also shortens leases.
    let beat = config.commit_interval.min(std::time::Duration::from_secs(5));
    let c_config = fg_coordinator::Config {
        commit_interval: config.commit_interval,
        window: 64 << 20,
        beat,
        lease_ttl: beat * 3,
    };
    let c = fg_coordinator::Coordinator::open(config.store, config.catalog, c_config).await?;
    c.set_key(fg_coordinator::sealing_key(&home().join(".fieldgraph").join("server"))?)?;
    let listen = std::env::var("FG_LISTEN").unwrap_or_else(|_| LISTEN.into());
    let (host, port) =
        listen.rsplit_once(':').ok_or_else(|| Error::Invalid(format!("FG_LISTEN {listen}")))?;
    let port: u16 = port.parse().map_err(|_| Error::Invalid(format!("FG_LISTEN {listen}")))?;
    let clients = Listener::bind_tcp(&listen, tls.clone()).await?;
    let nodes = Listener::bind_tcp(&format!("{host}:{}", if port == 0 { 0 } else { port + 1 }), tls).await?;
    eprintln!("fg server: clients on {}, nodes on {}", clients.addr(), nodes.addr());
    fg_coordinator::serve(c, clients, nodes).await
}

/// `fg node`: serves the coordinator at `--connect`.
async fn node(m: &ArgMatches) -> Result<()> {
    let addr =
        m.get_one::<String>("connect").ok_or_else(|| Error::Invalid("--connect is required".into()))?;
    let link = fg_embed::dial_cluster(addr).await?;
    let store =
        std::env::var("FG_STORE").map_err(|_| Error::Invalid("FG_STORE names the node's store".into()))?;
    let config = Config::at(&store).await?;
    let runtime = fg_model::Config::from_env(fg_model::Mode::Normal, |k| std::env::var(k).ok())?;
    let dir = home().join(".cache").join("fieldgraph").join("node");
    let mut node = fg_node::NodeConfig::new(config.store, config.launchers, dir, runtime);
    node.policy = m.get_one::<String>("policy").cloned();
    std::sync::Arc::new(fg_node::Node::new(node)?).serve(link).await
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
    Ok(Tls { ca: read(&ca_pem)?, cert: read(&cert_pem)?, key: read(&key_pem)?, stripes: 4, remote: true })
}

/// A secret read from stdin, as the one-row body of its request.
fn secret_batch(secret: &str) -> fg_embed::RecordBatch {
    fg_embed::secret(secret)
}
