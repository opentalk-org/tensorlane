//! `tl server`: the projects of a configuration over HTTP, with workers and gateways beside it.
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use tl_core::{Map, Result, invalid, runtime};
use tl_engine::{InputPlace, ProjectStore, RefsBackend};
use tl_gateway::{AppGateway, GatewayHandles, config_from_env};
use tl_mesh::{PeerListener, Relay};
use tl_repo::GitRepository;
use tl_run::Caller;
use tl_server::{Admission, Door, Server, ServerConfig, Tls, random_token};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::authority::Authority;
use super::cluster::{
    Cluster, Clusters, Joined, Part, address, join, location, peer_id, renewal, shared_inputs,
};
use super::config::{Config, ProjectConfig};
use super::{offer, stopped};
use crate::extension::HostOperations;
use crate::keys::{kek, registry};
use crate::paths::{private_dir, private_file};
use crate::project::{Project, Setup};
use crate::store::{Remotes, open};

/// The code of a project, in a repository of its own unless the configuration names one.
fn source(config: &Config, name: &str, project: &ProjectConfig) -> Result<std::path::PathBuf> {
    if let Some(source) = &project.source {
        let repo = GitRepository::open(source)
            .map_err(|error| invalid(format!("project {name}: {error}: {}", source.display())))?;
        // Requests get what is committed, and a commit has the files of the whole repository.
        if !repo.prefix().is_empty() {
            let message = "is only a directory of a Git repository, which a server cannot tell from the rest";
            return Err(invalid(format!("project {name}: {} {message}", source.display())));
        }
        return Ok(source.clone());
    }
    let own = config.root.join("repositories").join(name);
    if !own.exists() {
        GitRepository::init_sources(&own)?;
    }
    Ok(own)
}

async fn store(config: &Config, name: &str, project: &ProjectConfig) -> Result<ProjectStore> {
    let store = open(config.place(name, project)?).await?;
    match project.refs.unwrap_or(config.refs.backend).into() {
        RefsBackend::Postgres => store.start_on_postgres().await,
        RefsBackend::Object if store.backend == RefsBackend::Postgres => Err(invalid(format!(
            "project {name}: its refs are in PostgreSQL, but the configuration says object"
        ))),
        RefsBackend::Object => Ok(store),
    }
}

/// The part of this server in the cluster of one project.
struct Clustered {
    joined: Joined,
    /// Serves nodes that nobody can connect to.
    _relay: Arc<Relay>,
    renewing: JoinHandle<()>,
}

impl Drop for Clustered {
    fn drop(&mut self) {
        self.renewing.abort();
    }
}

/// Join the project with a mesh, and let others in.
async fn cluster(
    root: &Path,
    store: ProjectStore,
    listen: SocketAddr,
    inputs: Vec<InputPlace>,
    config: &Config,
) -> Result<(Clustered, Cluster)> {
    let authority = Arc::new(Authority::of(&store, config.certificate_lifetime()).await?);
    let (id, place) = (store.id.clone(), location(&store.place)?);
    let door = PeerListener::bind((listen.ip(), 0).into()).await?;
    let (server_id, relay_id) = (peer_id("server"), peer_id("relay"));
    let at = format!("{relay_id}@{}", door.local_addr());
    let relay = Arc::new(Relay::start(door, authority.certify(&relay_id)?.into())?);
    let shared = shared_inputs(&inputs);
    let part = Part {
        identity: authority.certify(&server_id)?,
        listen,
        relay: None,
        hidden: false,
        labels: Vec::new(),
        inputs,
        compute: config.compute,
    };
    let joined = join(root, store, part).await?;
    let renewing = {
        let (authority, mesh, relay) = (authority.clone(), joined.mesh.clone(), relay.clone());
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(renewal(authority.lifetime)).await;
                let renewed = authority.certify(&server_id).and_then(|own| mesh.renew(&own.into()));
                let renewed = renewed
                    .and_then(|()| authority.certify(&relay_id))
                    .and_then(|own| relay.renew(&own.into()));
                if let Err(error) = renewed {
                    eprintln!("cannot renew the certificate of this server: {error}");
                }
            }
        })
    };
    let cluster = Cluster { authority, store: id, location: place, relay: Some(at), inputs: shared };
    Ok((Clustered { joined, _relay: relay, renewing }, cluster))
}

/// The gateways that the environment asks for. They serve one project.
async fn gateways(
    projects: &Map<String, (Arc<Project>, String)>,
    token: &str,
    tls: Option<Tls>,
) -> Result<Option<GatewayHandles>> {
    let config = config_from_env();
    if config.sql.is_none() && config.metrics.is_none() && config.otlp.is_none() {
        return Ok(None);
    }
    let named = std::env::var("TL_PROJECT").ok().filter(|name| !name.is_empty());
    let (name, (project, branch)) = match &named {
        Some(name) => projects.get_key_value(name),
        None => projects.iter().next().filter(|_| projects.len() == 1),
    }
    .ok_or_else(|| invalid("gateways serve one project, name it in TL_PROJECT"))?;
    let app = AppGateway {
        engine: Arc::new(project.engine.clone()),
        telemetry: Arc::new(HostOperations { project: project.clone(), name: name.clone(), hosted: true }),
        project: name.clone(),
        caller: Caller::unlimited("gateway", project.store.id.clone()),
        token: token.to_owned(),
        branch: branch.clone(),
    };
    tl_gateway::start(config, app, tls.map(|tls| tls.acceptor())).await
}

pub async fn serve(path: &Path, listen: Option<SocketAddr>, json: bool) -> Result<()> {
    let config = Config::read(path)?;
    let listen = listen.unwrap_or(config.listen);
    config.check_address(listen)?;
    let (tls, stopped) = (config.tls()?, stopped()?);
    private_dir(&config.root)?;
    let listener = TcpListener::bind(listen).await.map_err(|error| runtime(format!("{listen}: {error}")))?;
    let token =
        private_file(&config.root.join("bootstrap.token"), || Ok(random_token()?.into_bytes().into()))?;
    let token =
        std::str::from_utf8(&token).map_err(|_| invalid("bootstrap.token is not text"))?.trim().to_owned();

    let meets = !config.worker.is_empty() || std::env::var_os("TL_PEER_ADDR").is_some();
    let mut peers = address()?;
    if config.project.len() > 1 {
        // Every project has peers of its own, which cannot share a port.
        peers.set_port(0);
    }
    let (mut projects, mut offered) = (Map::new(), Vec::new());
    let (mut members, mut clusters) = (Vec::new(), Map::new());
    for (name, entry) in &config.project {
        let (root, store) = (source(&config, name, entry)?, store(&config, name, entry).await?);
        let inputs = config.inputs(entry)?;
        let project = if meets {
            let (member, cluster) = cluster(&root, store, peers, inputs, &config).await?;
            clusters.insert(name.clone(), cluster);
            let project = member.joined.project.clone();
            members.push(member);
            project
        } else {
            let setup = Setup { inputs, compute: config.compute, member: None, remotes: Remotes::Hosted };
            Arc::new(Project::open(&root, store, setup)?)
        };
        let branch = entry.branch.clone().unwrap_or_else(|| "main".into());
        offered.push(offer(&project, name.clone(), branch.clone(), true)?);
        projects.insert(name.clone(), (project, branch));
    }
    let control = open(config.control()?).await?;
    let labels = config.worker.iter().map(|(name, worker)| (name.clone(), worker.labels.clone())).collect();
    let admission = meets.then(|| Arc::new(Clusters { projects: clusters, labels }) as Arc<dyn Admission>);
    let server = Server::new(ServerConfig {
        kek: kek(&control.id)?,
        registry: registry(&control, Some(&token))?,
        projects: offered,
        listed: Vec::new(),
        admission,
        visitors: None,
        assets: super::workbench::assets().ok(),
        url: config.public_url.clone(),
    })?;
    let gateways = gateways(&projects, &token, tls.clone()).await?;

    let address = listener.local_addr().map_err(runtime)?;
    let scheme = if tls.is_some() { "https" } else { "http" };
    let url = config.public_url.clone().unwrap_or_else(|| format!("{scheme}://{address}"));
    say(&url, gateways.as_ref(), json)?;
    let ended = server.serve(Door::Tcp(listener, tls), stopped).await;
    drop(gateways);
    // Others take over what still runs here once they know that it stopped.
    for (project, _) in projects.values() {
        project.executor.worker.stop().await;
    }
    let mut left = Ok(());
    for member in members {
        member.joined.stop().await;
        left = left.and(member.joined.leave().await);
    }
    ended.and(left)
}

fn say(url: &str, gateways: Option<&GatewayHandles>, json: bool) -> Result<()> {
    let sql = gateways.and_then(|open| open.pgwire.as_ref()).map(|open| open.local_addr());
    let metrics = gateways.and_then(|open| open.metrics.as_ref()).map(|open| open.local_addr());
    let mut out = std::io::stdout().lock();
    if json {
        let said = serde_json::json!({ "url": url, "sql": sql, "metrics": metrics });
        writeln!(out, "{said}").map_err(runtime)?;
    } else {
        writeln!(out, "Serving {url}").map_err(runtime)?;
        for (name, address) in [("PostgreSQL", sql), ("Metrics", metrics)] {
            if let Some(address) = address {
                writeln!(out, "{name} at {address}").map_err(runtime)?;
            }
        }
    }
    out.flush().map_err(runtime)
}
