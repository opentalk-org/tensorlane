//! `tl server`: the projects of a configuration over HTTP, with workers and gateways beside it.
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use tl_core::{Map, Result, invalid, runtime};
use tl_engine::{InputPlace, ProjectStore, RefsBackend};
use tl_mesh::{PeerListener, Relay};
use tl_repo::GitRepository;
use tl_server::{Admission, Door, Server, ServerConfig, random_token};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use url::{Host, Url};

use super::authority::Authority;
use super::cluster::{
    Cluster, Clusters, Joined, Part, address, join, location, peer_id, renewal, shared_inputs,
};
use super::config::{Config, ProjectConfig};
use super::gateways::{Gateways, gateways};
use super::{offer, stopped};
use crate::extension::HostOperations;
use crate::keys::{kek, registry};
use crate::paths::{private_dir, private_file};
use crate::project::{Project, Setup};
use crate::source::Siblings;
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

/// The host in `url`, unless only this machine reaches it.
fn remote_host(url: &str) -> Option<String> {
    let url = Url::parse(url).ok()?;
    let host = url.host()?;
    let here = match &host {
        Host::Domain(name) => {
            let name = name.trim_end_matches('.');
            name == "localhost" || name.ends_with(".localhost")
        }
        Host::Ipv4(ip) => ip.is_loopback() || ip.is_unspecified(),
        Host::Ipv6(ip) => ip.is_loopback() || ip.is_unspecified(),
    };
    (!here).then(|| host.to_string())
}

/// Where nodes reach a relay that listens at `bound`. `None` if nobody said which address of this machine that is, or if
/// it is only for this machine while clients come from others.
fn relay_address(bound: SocketAddr, named: Option<&str>, public_url: Option<&str>) -> Option<String> {
    if let Some(named) = named {
        return Some(named.to_owned());
    }
    match public_url.and_then(remote_host) {
        Some(host) if bound.ip().is_unspecified() => Some(format!("{host}:{}", bound.port())),
        Some(_) if bound.ip().is_loopback() => None,
        None if bound.ip().is_unspecified() => None,
        _ => Some(bound.to_string()),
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
    let at = config.relay_listen.unwrap_or_else(|| (listen.ip(), 0).into());
    let door =
        PeerListener::bind(at).await.map_err(|error| runtime(format!("the relay at {at}: {error}")))?;
    let (server_id, relay_id) = (peer_id("server"), peer_id("relay"));
    let at = relay_address(door.local_addr(), config.relay_addr.as_deref(), config.public_url.as_deref());
    if at.is_none() {
        eprintln!(
            "the relay listens at {}, which is no address for other machines: nodes there with TL_PEER_RELAY=1 need \
             relay_listen, and relay_addr if public_url does not name this machine",
            door.local_addr()
        );
    }
    let at = at.map(|at| format!("{relay_id}@{at}"));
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
    let cluster = Cluster { authority, store: id, location: place, relay: at, inputs: shared };
    Ok((Clustered { joined, _relay: relay, renewing }, cluster))
}

pub async fn serve(path: &Path, listen: Option<SocketAddr>, json: bool) -> Result<()> {
    let config = Config::read(path)?;
    let listen = listen.unwrap_or(config.listen);
    config.check_address(listen)?;
    let (tls, stopped) = (config.tls()?, stopped()?);
    let assets = super::workbench::assets()?;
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
    let mut roots = Vec::new();
    for (name, entry) in &config.project {
        roots.push((name.clone(), source(&config, name, entry)?));
    }
    let siblings = Siblings::new(roots.clone());
    for ((name, entry), (_, root)) in config.project.iter().zip(roots) {
        let store = store(&config, name, entry).await?;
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
        let extension = HostOperations::new(project.clone(), name.clone(), true);
        offered.push(offer(extension, branch.clone(), siblings.clone())?);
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
        assets,
        url: config.public_url.clone(),
    })?;
    let gateways = gateways(&projects, &server, &token, tls.clone()).await?;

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

fn say(url: &str, gateways: Option<&Gateways>, json: bool) -> Result<()> {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn at(bound: &str, named: Option<&str>, url: Option<&str>) -> Option<String> {
        relay_address(bound.parse().unwrap(), named, url)
    }

    #[test]
    fn nodes_hear_an_address_of_the_relay_that_they_can_reach() {
        let url = Some("https://tl.example.com/");
        for bound in ["127.0.0.1:5", "0.0.0.0:5", "10.0.0.1:5"] {
            assert_eq!(at(bound, Some("relay.example.com:9"), url).unwrap(), "relay.example.com:9");
        }
        for bound in ["0.0.0.0:5", "[::]:5"] {
            assert_eq!(at(bound, None, url).unwrap(), "tl.example.com:5");
            assert_eq!(at(bound, None, Some("https://[2001:db8::1]:443")).unwrap(), "[2001:db8::1]:5");
            for local in [None, Some("http://127.0.0.1:7750"), Some("http://0.0.0.0:7750")] {
                assert_eq!(at(bound, None, local), None, "nobody knows which address that is");
            }
        }
        assert_eq!(at("10.0.0.1:5", None, url).unwrap(), "10.0.0.1:5");
    }

    #[test]
    fn a_relay_of_this_machine_is_only_for_this_machine() {
        for bound in ["127.0.0.1:5", "[::1]:5"] {
            assert_eq!(at(bound, None, Some("https://tl.example.com")), None);
            assert_eq!(at(bound, None, Some("https://203.0.113.7:7750")), None);
            for url in ["http://127.0.0.1:7750", "https://localhost", "https://a.localhost", "http://[::1]:1"]
            {
                assert_eq!(at(bound, None, Some(url)).unwrap(), bound, "{url}");
            }
            assert_eq!(at(bound, None, None).unwrap(), bound);
        }
    }
}
