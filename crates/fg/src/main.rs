//! The fg CLI: `fg server`, `fg node`, and the client commands of `cli::Cmd`.

#![recursion_limit = "256"] // restoring a catalog nests futures over lance reads deeper than 128

mod cli;
mod export;
mod fleet;
mod lane;
mod projects;
mod ssh;
mod tls;
mod views;

use clap::{Arg, ArgAction, ArgMatches, Command, Subcommand};
use fg_embed::{Client, Config, Embed};
use fg_link::Listener;
use fg_model::{Error, Result};
use std::io::Read;
use std::path::PathBuf;

/// Location flags every client command takes.
pub(crate) fn located(c: Command) -> Command {
    let opt = |n: &'static str, env: &'static str, help: &'static str| {
        Arg::new(n).long(n).env(env).global(true).help(help)
    };
    c.arg(opt("project", "FG_PROJECT", "Project name"))
        .arg(
            opt("store", "FG_STORE", "Local or S3 store URI (conflicts with --cluster)")
                .conflicts_with("cluster"),
        )
        .arg(opt("cluster", "FG_CLUSTER", "Cluster coordinator URL"))
        .arg(opt("profile", "FG_PROFILE", "Profile name from fg.toml"))
        .arg(
            Arg::new("json")
                .long("json")
                .action(ArgAction::SetTrue)
                .global(true)
                .help("Output machine-readable JSON"),
        )
}

/// `root` with the client commands of `Cmd`.
pub(crate) fn commands(root: Command) -> Command {
    let names = cli::Cmd::augment_subcommands(Command::new("fg"));
    let names: Vec<String> = names.get_subcommands().map(|c| c.get_name().to_owned()).collect();
    names.into_iter().fold(cli::Cmd::augment_subcommands(root), |root, n| root.mut_subcommand(n, plain))
}

/// A derived command as the CLI shows it: each value named by its id (`<job>`, not `<JOB>`), a bare group an error rather than its help, and the location flags on each leaf.
fn plain(c: Command) -> Command {
    let named = |a: Arg| match a.get_action().takes_values() {
        true => {
            let name = clap::builder::Str::from(a.get_id().clone());
            a.value_name(name)
        }
        false => a,
    };
    let subs: Vec<String> = c.get_subcommands().map(|s| s.get_name().to_owned()).collect();
    let c = c.mut_args(named).arg_required_else_help(false);
    match subs.is_empty() {
        true => located(c),
        false => subs.into_iter().fold(c, |c, n| c.mut_subcommand(n, plain)),
    }
}

/// The deepest subcommand's matches: where the location flags are.
pub(crate) fn leaf(m: &ArgMatches) -> &ArgMatches {
    m.subcommand().map_or(m, |(_, sub)| leaf(sub))
}

/// Client and node ports of `fg server`; `FG_LISTEN=<host>:0` binds both to free ports (tests).
const LISTEN: &str = "0.0.0.0:7700";

fn root() -> Command {
    let server = Command::new("server")
        .about("Run the coordinator")
        .arg(
            Arg::new("store")
                .long("store")
                .env("FG_STORE")
                .required(true)
                .help("Store URI for catalog and tables"),
        )
        .arg(
            Arg::new("force-takeover")
                .long("force-takeover")
                .action(ArgAction::SetTrue)
                .help("Take over an active store lock"),
        )
        .arg(
            Arg::new("snapshot-interval")
                .long("snapshot-interval")
                .default_value("60s")
                .help("Catalog snapshot interval"),
        );
    let node = Command::new("node")
        .about("Run a worker node")
        .arg(Arg::new("connect").long("connect").env("FG_CLUSTER").help("Coordinator URL to connect to"))
        .arg(Arg::new("runtime").long("runtime").help("Worker runtime (process, docker)"))
        .arg(Arg::new("policy").long("policy").help("Scheduling policy label"))
        .arg(Arg::new("memory").long("memory").help("Memory budget for workers (e.g. 16GB)"))
        .arg(
            Arg::new("check")
                .long("check")
                .action(ArgAction::SetTrue)
                .help("Check host dependencies and exit"),
        )
        .subcommand(
            Command::new("join")
                .about("Join the cluster a join URI names")
                .arg(Arg::new("uri").required(true).help("Cluster join URI")),
        );
    let start = Command::new("start")
        .about("Start a manual worker for NAME's ops until `fg worker stop NAME`")
        .arg(Arg::new("name").required(true).help("Worker pool name"))
        .arg(Arg::new("connect").long("connect").env("FG_CLUSTER").required(true).help("Coordinator URL"));
    let add = Command::new("add")
        .about("Add a worker node over SSH")
        .arg(Arg::new("target").required(true).help("SSH destination (user@host)"))
        .arg(Arg::new("cluster").long("cluster").env("FG_CLUSTER").required(true).help("Coordinator URL"))
        .arg(Arg::new("project").long("project").env("FG_PROJECT").help("Project name"));
    let fg = Command::new("fg")
        .about("Fieldgraph: streaming dataflow & ML pipeline runtime")
        .version(env!("CARGO_PKG_VERSION"))
        .subcommand_required(true);
    let fg = commands(fg)
        .mut_subcommand("worker", |w| w.subcommand(start))
        .mut_subcommand("cluster", |c| c.subcommand(server).subcommand(node).subcommand(add));
    lane::commands(views::commands(fg, located), located)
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
        Some(("cluster", c)) => match c.subcommand() {
            Some(("server", s)) => server(s).await.map(|()| 0),
            Some(("node", n)) if n.get_flag("check") => {
                let missing = fg_node::check();
                missing.iter().for_each(|d| println!("missing: {d}"));
                Ok(i32::from(!missing.is_empty()))
            }
            Some(("node", n)) => node(n, None).await.map(|()| 0),
            Some(("add", add)) => {
                let s = |n: &str| add.get_one::<String>(n).cloned();
                ssh::add(
                    &s("target").expect("required"),
                    &s("cluster").expect("required"),
                    s("project").as_deref(),
                )
                .await
                .map(|()| 0)
            }
            _ => client(m).await,
        },
        Some(("worker", w)) if w.subcommand_name() == Some("start") => {
            let start = w.subcommand_matches("start").expect("start");
            node(start, start.get_one::<String>("name").cloned()).await.map(|()| 0)
        }
        _ => client(m).await,
    }
}

/// One client command: its request, the reply printed, and the answer rows.
async fn client(m: &ArgMatches) -> Result<i32> {
    if let Some(code) = lane::dispatch(m).await? {
        return Ok(code);
    }
    if let Some(view) = views::matched(m) {
        return views::run(view?).await;
    }
    let cmd =
        <cli::Cmd as clap::FromArgMatches>::from_arg_matches(m).map_err(|e| Error::Invalid(e.to_string()))?;
    let (leaf, stdin, cluster_wide) = (leaf(m), cmd.reads_stdin(), cmd.cluster_wide());
    let rpc = cmd.rpc()?;
    let format = cli::Format::from_env(std::env::var("FG_SQL_FORMAT").ok().as_deref())?;
    let mut body = vec![];
    if stdin {
        let mut secret = String::new();
        std::io::stdin().read_to_string(&mut secret).map_err(|e| Error::Invalid(format!("stdin: {e}")))?;
        body.push(fg_embed::secret(secret.trim_end_matches('\n'))); // the one-row body
    }
    let readonly = matches!(rpc, fg_model::rpc::Rpc::Sql { .. } | fg_model::rpc::Rpc::Status { .. });
    let (reply, rows) = connect_mode(leaf, cluster_wide, readonly).await?.rpc(rpc.clone(), body).await?;
    let (text, code) = match &reply {
        fg_model::rpc::Reply::Doctor(checks) if leaf.get_flag("json") => {
            (serde_json::to_string(checks).expect("checks serialize"), checks.iter().any(|c| !c.ok) as i32)
        }
        _ => cli::print(&rpc, &reply),
    };
    if leaf.get_flag("json") && matches!(reply, fg_model::rpc::Reply::Status { .. }) {
        // One JSON object: the job's state and its ops' rows (total, rates, ETA, stall).
        let mut status: serde_json::Value = serde_json::from_str(&text).expect("status is JSON");
        let ops = views::array(&cli::rows(cli::Format::Json, &rows)?);
        status["ops"] = serde_json::from_str(&ops).map_err(|e| Error::Failed(format!("rows: {e}")))?;
        println!("{status}");
        return Ok(code);
    }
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
pub(crate) async fn connect(m: &ArgMatches, cluster_wide: bool) -> Result<Conn> {
    connect_mode(m, cluster_wide, false).await
}

pub(crate) async fn connect_readonly(m: &ArgMatches, cluster_wide: bool) -> Result<Conn> {
    connect_mode(m, cluster_wide, true).await
}

async fn connect_mode(m: &ArgMatches, cluster_wide: bool, readonly: bool) -> Result<Conn> {
    let s = |n: &str| m.get_one::<String>(n).cloned();
    let prof = if let Some(name) = s("profile") {
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let manifest = fg_lane::FgManifest::load(&cwd);
        let p = manifest.profiles.get(&name).ok_or_else(|| {
            Error::Invalid(format!(
                "unknown profile '{name}' (not defined under [profiles.{name}] in fg.toml)"
            ))
        })?;
        Some(p.clone())
    } else {
        None
    };
    let cluster = s("cluster").or_else(|| prof.as_ref().and_then(|p| p.cluster.clone()));
    let project_opt = s("project").or_else(|| prof.as_ref().and_then(|p| p.project.clone()));
    let store_opt = s("store").or_else(|| prof.as_ref().and_then(|p| p.store.clone()));
    if let Some(cluster) = cluster {
        // Tokens and stores are the cluster's; the rest belongs to a project.
        let project = project_opt.filter(|_| !cluster_wide);
        return Ok(Conn::Cluster(Client::new(fg_embed::dial_cluster(&cluster, project.as_deref()).await?)));
    }
    let project = project_opt.ok_or_else(|| Error::Invalid("--project or FG_PROJECT is required".into()))?;
    let store = store_opt.unwrap_or_else(|| home().join(".fieldgraph").join(&project).display().to_string());
    let cfg = Config::at(&store).await?;
    let local = if readonly { Embed::open_readonly(cfg).await? } else { Embed::open(cfg).await? };
    local.rpc(fg_model::rpc::Rpc::Open { project, store: Some(store) }, vec![]).await?;
    Ok(Conn::Local(local))
}

pub(crate) enum Conn {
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
/// server holds the store lease while it runs and snapshots the catalog as it starts, then each
/// `--snapshot-interval` that saw a commit, off the commit path, and on a clean stop (SIGTERM, Ctrl-C).
async fn server(m: &ArgMatches) -> Result<()> {
    let store = m.get_one::<String>("store").expect("required");
    let every = interval(m.get_one::<String>("snapshot-interval").expect("defaulted"))?;
    let mut config = Config::at(store).await?;
    let ca = tls::Ca::open(&home().join(".fieldgraph").join("server"))?;
    let tls = ca.tls.clone();
    let listen = std::env::var("FG_LISTEN").unwrap_or_else(|_| LISTEN.into());
    let (clients, nodes) = bind(&listen, &tls).await?;
    let force = m.get_flag("force-takeover");
    if force {
        eprintln!("fg server: WARNING: --force-takeover takes the store from its coordinator, which stops");
    }
    let id = coordinator_id()?;
    let holder = fg_store::lease::Holder { id, addr: clients.addr(), clock: fg_store::lease::wall() };
    // Nothing changes the store or the catalog before the lease is held; meanwhile the snapshot's
    // seq is read and the projects restore (their catalogs are this host's, their claims creates).
    let (lease, newest, warm) = futures::join!(
        fg_store::lease::acquire(&config.store, holder, force),
        fg_store::snapshot::newest(&config.store),
        async { Ok::<_, Error>(fleet::warm(store, fg_store::placement::dirs(&config.store).await?)) }
    );
    let (lease, warm) = (std::sync::Arc::new(lease?), warm?);
    config.catalog = fg_store::snapshot::recover(config.catalog, &config.store, newest?).await?;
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
    let joins = advertised(&nodes.addr());
    let projects = projects::Projects::new((store, cat.clone()), c_config, c, (ca, joins, warm));
    let (mut restart, listening) = (projects.restart.subscribe(), clients.addr());
    projects.cluster.set_projects(projects.clone()); // `fg cluster token` without a project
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
        _ = restart.changed() => {}
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    // A clean stop: one last snapshot of every catalog, then the lease goes.
    snapshots(all_last(last).await).await;
    if let Ok(lease) = std::sync::Arc::try_unwrap(lease) {
        lease.release().await?;
    }
    match restart.borrow().clone() {
        Some(bin) => Err(fleet::exec(&bin, &[("FG_LISTEN", &listening)])), // `fg update`
        None => Ok(()),
    }
}

/// The client listener at `listen` and the node listener on the port after it. On port 0 the pair
/// is free ports, so a restart (`fg update`) binds both again from the client address alone.
async fn bind(listen: &str, tls: &fg_link::Tls) -> Result<(Listener, Listener)> {
    let bad = || Error::Invalid(format!("FG_LISTEN {listen}"));
    let (host, port) = listen.rsplit_once(':').ok_or_else(bad)?;
    let port: u16 = port.parse().map_err(|_| bad())?;
    for _ in 0..64 {
        let clients = Listener::bind_tcp(&format!("{host}:{port}"), tls.clone()).await?;
        let next = clients.addr().rsplit_once(':').and_then(|(_, p)| p.parse::<u16>().ok()?.checked_add(1));
        match next.map(|next| async move { Listener::bind_tcp(&format!("{host}:{next}"), tls.clone()).await })
        {
            Some(nodes) => match nodes.await {
                Ok(nodes) => return Ok((clients, nodes)),
                Err(e) if port != 0 => return Err(e),
                Err(_) => {}
            },
            None if port != 0 => return Err(bad()),
            None => {}
        }
    }
    Err(Error::Failed(format!("no free pair of ports on {host}")))
}

/// The node address a join URI names: the listener's, or `FG_HOST` at its port when it listens
/// on every interface.
fn advertised(addr: &str) -> String {
    let (host, port) = addr.rsplit_once(':').unwrap_or((addr, ""));
    let any = host.trim_matches(['[', ']']).parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_unspecified());
    match any {
        true => format!("{}:{port}", std::env::var("FG_HOST").unwrap_or_else(|_| "localhost".into())),
        false => addr.to_owned(),
    }
}

/// Snapshots each catalog of `all` (failures are printed: the next tick tries again).
async fn snapshots(all: Vec<(fg_store::catalog::Catalog, fg_store::objstore::Store)>) {
    for (cat, owned) in all {
        if let Err(e) = fg_store::snapshot::changed(&cat, &owned).await {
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
/// `FG_STORE`, else where the server keeps them; `fg worker start NAME` (`hand`) runs one serving only worker NAME.
async fn node(m: &ArgMatches, hand: Option<String>) -> Result<()> {
    let (addr, cluster) = match m.subcommand().filter(|(name, _)| *name == "join").map(|(_, j)| j) {
        Some(j) => joined(j.get_one::<String>("uri").expect("required")).await?,
        None => {
            let addr = m
                .get_one::<String>("connect")
                .ok_or_else(|| Error::Invalid("--connect is required".into()))?;
            let (ca, token) = (fg_link::Tls::cluster_ca()?, std::env::var("FG_TOKEN").ok());
            (addr.clone(), fg_link::Tls { ca, cert: vec![], key: vec![], remote: true, token })
        }
    };
    let dir = home().join(".cache").join("fieldgraph").join("node");
    let policy = cli::read_policy(m.try_get_one::<String>("policy").ok().flatten().cloned())?;
    fg_node::Guard::node(policy.as_deref())?; // a bad policy fails before the node joins
    projects::node((&addr, cluster), std::env::var("FG_STORE").ok(), dir, policy, hand).await
}

/// `fg node join URI`: the cluster's address, and the TLS that trusts the CA the URI pins and
/// presents its token. The CA is kept as `~/.fieldgraph/ca.pem`, where dials to peers find it.
async fn joined(uri: &str) -> Result<(String, fg_link::Tls)> {
    let join = tls::Join::parse(uri)?;
    let probe = join.clone();
    let ca = tokio::task::spawn_blocking(move || probe.fetch_ca())
        .await
        .map_err(|e| Error::Failed(e.to_string()))??;
    let dir = home().join(".fieldgraph");
    let io = |e: std::io::Error| Error::Failed(format!("{}: {e}", dir.display()));
    std::fs::create_dir_all(&dir).map_err(io)?;
    std::fs::write(dir.join("ca.pem"), &ca).map_err(io)?;
    Ok((join.addr, fg_link::Tls { ca, cert: vec![], key: vec![], remote: true, token: join.token }))
}

fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").unwrap_or_default())
}
