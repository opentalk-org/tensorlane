//! `fg server` and `fg node` entrypoints, TLS listener binding, and periodic Value-Edge catalog snapshots.

use crate::{cli, fleet, home, projects, tls};
use clap::ArgMatches;
use fg_embed::Config;
use fg_link::Listener;
use fg_model::{Error, Result};
use std::path::Path;

/// Client and node ports of `fg server`; `FG_LISTEN=<host>:0` binds both to free ports (tests).
const LISTEN: &str = "0.0.0.0:7700";

async fn store_dirs(store: &str, obj: &fg_store::objstore::Store) -> Vec<String> {
    let base = store.strip_prefix("file://").unwrap_or(store);
    if !base.contains("://") {
        let Ok(rd) = std::fs::read_dir(Path::new(base)) else { return vec![] };
        return rd
            .filter_map(|e| e.ok())
            .filter(|e| e.path().is_dir())
            .filter_map(|e| e.file_name().into_string().ok())
            .collect();
    }
    obj.top_prefixes().await
}

pub(crate) async fn server(m: &ArgMatches) -> Result<()> {
    let store = m.get_one::<String>("store").expect("required");
    let every = interval(m.get_one::<String>("snapshot-interval").expect("defaulted"))?;
    let config = Config::at(store).await?;
    let ca = tls::Ca::open(&home().join(".fieldgraph").join("server"))?;
    let tls = ca.tls.clone();
    let listen = std::env::var("FG_LISTEN").unwrap_or_else(|_| LISTEN.into());
    let (clients, nodes) = bind(&listen, &tls).await?;
    let force = m.get_flag("force-takeover");
    if force {
        eprintln!("fg server: WARNING: --force-takeover takes the store from its coordinator, which stops");
    }
    let id = coordinator_id()?;
    let holder =
        fg_store::lease::Holder { id: id.clone(), addr: clients.addr(), clock: fg_store::lease::wall() };
    let (lease, dirs) = futures::join!(
        fg_store::lease::acquire(&config.store, holder, force),
        store_dirs(store, &config.store)
    );
    let (lease, warm) = (std::sync::Arc::new(lease?), fleet::warm(store, dirs));
    let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64;
    config.catalog.ve().takeover_and_replay(&config.store, &id, now).await?;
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
pub(crate) async fn snapshots(all: Vec<(fg_coordinator::Catalog, fg_store::objstore::Store)>) {
    for (cat, owned) in all {
        if let Err(e) = cat.ve().snapshot_sqlite(&owned).await {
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
pub(crate) async fn node(m: &ArgMatches, hand: Option<String>) -> Result<()> {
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
