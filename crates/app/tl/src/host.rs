//! The local side of the command line: stores of checkouts, their secrets and tokens, and the services.
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use tl_api::{
    ActorPeer, AppAccess, AppRequest, Health, OpenActor, RemovalPreview, Reply, Resources, Secrets, Source,
    Tokens,
};
use tl_cli::{Endpoint, LocalHost, LocalProject, Opened, Service};
use tl_core::{Error, Map, Result, Set, runtime};
use tl_engine::{Engine, SecretGrants};
use tl_run::{Caller, GcPolicy, NodeCapacity, NodeHealth, NodeUsage};
use tl_types::PeerInfo;
use tl_worker::HostCapacity;

use crate::executor::usable_gpus;
use crate::keys::{registry, vault};
use crate::paths::{cache, private_dir};
use crate::project::{Project, Setup};
use crate::serve::{hosted, node, owner, workbench};
use crate::source::blocking;
use crate::store::{self, removal};

pub struct Host;

pub async fn project(local: &LocalProject) -> Result<Project> {
    Project::open(&local.root, store::of(local).await?, Setup::local(&local.root)?)
}

async fn opened(project: Project) -> Result<Opened> {
    let (store, retention) = (project.store.id.clone(), project.store.retention().await?);
    Ok(Opened { engine: Arc::new(project.engine), store, retention })
}

/// A share of the slots of a node, of which each has one CPU. A small node has one too.
fn slots(cpu_millis: u32) -> usize {
    if cpu_millis == 0 { 0 } else { (cpu_millis / 1000).max(1) as usize }
}

/// This process as a node: what its worker may use in all, and what no running work has reserved.
fn this_node(project: &Project) -> Result<NodeCapacity> {
    // The cache itself may be open to others. What programs write to lies in private directories below it.
    let scratch = cache()?.join("scratch");
    private_dir(&scratch)?;
    let sample = HostCapacity::sample(&scratch, usable_gpus())?;
    let admission = project.executor.worker.admission();
    let open = project.executor.open();
    let (total, free) = if open { (admission.total(), admission.available()) } else { Default::default() };
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
    let slots = slots(total.cpu_millis);
    // Reading an input takes a part of a CPU, which leaves the slot to others.
    let available = (free.cpu_millis as usize * slots).div_ceil(total.cpu_millis.max(1) as usize);
    Ok(NodeCapacity {
        usage: NodeUsage {
            resident_bytes: sample.resident_bytes,
            available_ram_bytes: sample.budget.ram_bytes,
            free_disk_bytes: sample.budget.disk_bytes,
            cpu_time_us: sample.cpu_time_us,
            throttled_us: sample.throttled_us,
            ..NodeUsage::default()
        },
        cpu_millis: total.cpu_millis,
        ram_bytes: total.ram_bytes,
        disk_bytes: total.disk_bytes,
        gpu_millis: total.gpu_millis,
        gpus: total.gpu_millis / 1000,
        vram_bytes: (total.gpu_millis > 0).then_some(total.vram_bytes),
        slots,
        available,
        last_seen_ms: u64::try_from(now.as_millis()).map_err(runtime)?,
        health: NodeHealth::of(slots, available),
    })
}

/// Another peer as it told the cluster. It says what it offers and not how much of that is in use.
fn peer(info: PeerInfo) -> (String, NodeCapacity) {
    let slots = slots(info.cpu_millis);
    let node = NodeCapacity {
        usage: NodeUsage {
            available_ram_bytes: info.ram_bytes,
            free_disk_bytes: info.free_disk_bytes,
            ..NodeUsage::default()
        },
        cpu_millis: info.cpu_millis,
        ram_bytes: info.ram_bytes,
        disk_bytes: info.free_disk_bytes,
        gpu_millis: info.gpu_millis,
        gpus: info.gpu_millis / 1000,
        vram_bytes: info.vram_bytes,
        slots,
        available: slots,
        last_seen_ms: info.heartbeat_ms,
        health: NodeHealth::of(slots, slots),
    };
    (info.peer_id, node)
}

/// The nodes that work for a project: the live peers of its cluster, or this process alone. Fails if the payload
/// storage does not answer. The server knows how many queries are open.
pub async fn resources(project: &Arc<Project>, caller: &Caller) -> Result<Resources> {
    project.store.check().await?;
    let active_runs = project.engine.active_runs(caller).await?.len();
    let mut nodes = match &project.member {
        Some(member) => member.mesh.peers_now().await?.into_iter().map(peer).collect(),
        None => Map::new(),
    };
    let name = project.member.as_ref().map_or_else(|| "local".to_owned(), |member| member.peer.clone());
    let own = project.clone();
    nodes.insert(name, blocking(move || this_node(&own)).await?);
    let sum = |of: fn(&NodeCapacity) -> usize| nodes.values().map(of).sum();
    let (execution_slots, available_slots) = (sum(|node| node.slots), sum(|node| node.available));
    // Queries run in this process, also when it computes nothing else.
    let query_slots = std::thread::available_parallelism().map_err(runtime)?.get();
    Ok(Resources {
        recovery: None,
        health: Health {
            store: project.store.id.clone(),
            owner_term: 0,
            active_queries: 0,
            active_runs: u32::try_from(active_runs).map_err(runtime)?,
        },
        nodes,
        execution_slots,
        available_slots,
        query_slots,
        available_queries: query_slots,
    })
}

#[async_trait]
impl LocalHost for Host {
    async fn open(&self, local: &LocalProject) -> Result<Opened> {
        opened(project(local).await?).await
    }

    async fn open_existing(&self, root: &Path, address: &str, login: Option<&Endpoint>) -> Result<Opened> {
        let store = store::existing(root, address).await?;
        let remotes = store::Remotes::Local { root: root.to_owned(), login: login.cloned() };
        // Nothing runs there, so the inputs of pipelines have no say in it.
        let setup = Setup { inputs: Vec::new(), compute: false, member: None, remotes };
        opened(Project::open(root, store, setup)?).await
    }

    async fn grants(&self, local: &LocalProject, names: Set<String>) -> Result<SecretGrants> {
        if names.is_empty() {
            return Ok(SecretGrants::new());
        }
        let vault = vault(&store::of(local).await?)?;
        let known: Set<_> = vault.list().await?.into_iter().filter(|name| names.contains(name)).collect();
        vault.grants(&known).await
    }

    async fn secrets(&self, local: &LocalProject, request: Secrets) -> Result<Vec<String>> {
        let vault = vault(&store::of(local).await?)?;
        match request {
            Secrets::List => {}
            // The names are the only answer that this has room for, and a value must not be mistaken for one.
            Secrets::Get { name } => {
                return Err(Error::PermissionDenied(format!("the value of {name} stays sealed")));
            }
            Secrets::Set { name, value } => vault.set(&name, &value).await?,
            Secrets::Remove { name } => vault.remove(&name).await?,
        }
        vault.list().await
    }

    async fn tokens(&self, local: &LocalProject, request: Tokens) -> Result<Reply> {
        let store = store::of(local).await?;
        let registry = registry(&store, None)?;
        match request {
            Tokens::List => {}
            Tokens::Create { name, preset, access } => {
                let mut access = *access;
                if let Some(preset) = preset {
                    access.add(&preset)?;
                }
                let (token, secret) = registry.create(&store.id, &name, access).await?;
                return Ok(Reply::Token { token: Box::new(token), secret });
            }
            Tokens::Revoke { token } => registry.revoke(&store.id, &token).await?,
        }
        Ok(Reply::Tokens(registry.list(&store.id).await?))
    }

    async fn set_retention(&self, local: &LocalProject, policy: &GcPolicy) -> Result<()> {
        store::of(local).await?.set_retention(policy).await
    }

    async fn resources(&self, local: &LocalProject) -> Result<Resources> {
        let project = Arc::new(project(local).await?);
        resources(&project, &Caller::unlimited("local", project.store.id.clone())).await
    }

    async fn endpoint(&self, local: &LocalProject) -> Result<Endpoint> {
        owner::endpoint(local, &store::of(local).await?.id).await
    }

    async fn attach_app(
        &self,
        local: &LocalProject,
        request: AppRequest,
    ) -> Result<(AppAccess, BoxFuture<'static, ()>)> {
        owner::attach(local, &store::of(local).await?.id, request).await
    }

    async fn open_actor(
        &self,
        local: &LocalProject,
        request: OpenActor<Source>,
    ) -> Result<(ActorPeer, BoxFuture<'static, Result<()>>)> {
        crate::actor::open(project(local).await?, local, request).await
    }

    async fn preview_removal(&self, local: &LocalProject) -> Result<Option<RemovalPreview>> {
        removal::preview(local).await
    }

    async fn remove(&self, local: &LocalProject, preview: &RemovalPreview) -> Result<()> {
        removal::remove(local, preview).await
    }

    async fn serve(&self, service: Service, json: bool) -> Result<u8> {
        match service {
            Service::Workbench { projects, scan, listen, view, visitors } => {
                let window = workbench::Window { projects, scan, listen, view, visitors };
                workbench::serve(window, json).await?;
            }
            Service::Server { setup, listen } => hosted::serve(&setup, listen, json).await?,
            Service::Node { join } => node::serve(join, json).await?,
            Service::Tune { scale, drain } => node::tune(scale, drain, json).await?,
        }
        Ok(0)
    }
}
