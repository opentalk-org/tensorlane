//! The local side of the command line: stores of checkouts, their secrets and tokens, and the services.
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use tl_api::{
    ActorPeer, AppAccess, AppRequest, Health, OpenActor, RemovalPreview, Reply, Resources, Secrets, Source,
    Tokens,
};
use tl_cli::{Endpoint, LocalHost, LocalProject, Opened, Service};
use tl_core::{Error, Map, Result, Set, runtime};
use tl_engine::{Engine, ProjectStore, SecretGrants};
use tl_run::{Caller, GcPolicy, NodeCapacity, NodeHealth, NodeUsage};
use tl_worker::HostCapacity;

use crate::executor::gpus;
use crate::keys::{registry, vault};
use crate::paths::{cache, private_dir};
use crate::project::{Project, Setup};
use crate::serve::{hosted, node, owner, workbench};
use crate::store::{self, removal};

pub struct Host;

pub async fn project(local: &LocalProject) -> Result<Project> {
    Project::open(&local.root, store::of(local).await?, Setup::local()?)
}

/// What this machine offers now, as `Resources` describes a node.
pub fn capacity() -> Result<NodeCapacity> {
    // The cache itself may be open to others. What programs write to lies in private directories below it.
    let scratch = cache()?.join("scratch");
    private_dir(&scratch)?;
    let HostCapacity { budget, resident_bytes, cpu_time_us, throttled_us } =
        HostCapacity::sample(&scratch, gpus())?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(runtime)?;
    let slots = (budget.cpu_millis / 1000).max(1) as usize;
    Ok(NodeCapacity {
        usage: NodeUsage {
            resident_bytes,
            available_ram_bytes: budget.ram_bytes,
            free_disk_bytes: budget.disk_bytes,
            cpu_time_us,
            throttled_us,
            ..NodeUsage::default()
        },
        cpu_millis: budget.cpu_millis,
        ram_bytes: budget.ram_bytes,
        disk_bytes: budget.disk_bytes,
        gpu_millis: budget.gpu_millis,
        gpus: budget.gpu_millis / 1000,
        vram_bytes: (budget.gpu_millis > 0).then_some(budget.vram_bytes),
        slots,
        available: slots,
        last_seen_ms: u64::try_from(now.as_millis()).map_err(runtime)?,
        health: NodeHealth::Ready,
    })
}

/// Capacity of this machine. Fails if the payload storage does not answer.
pub async fn resources(store: &ProjectStore, active_runs: usize) -> Result<Resources> {
    store.check().await?;
    let node = capacity()?;
    let slots = node.slots;
    let active = u32::try_from(active_runs).map_err(runtime)?;
    Ok(Resources {
        recovery: None,
        nodes: Map::from([("local".to_owned(), node)]),
        health: Health { store: store.id.clone(), owner_term: 0, active_queries: 0, active_runs: active },
        execution_slots: slots,
        available_slots: slots,
        query_slots: slots,
        available_queries: slots,
    })
}

#[async_trait]
impl LocalHost for Host {
    async fn open(&self, local: &LocalProject) -> Result<Opened> {
        let project = project(local).await?;
        let (store, retention) = (project.store.id.clone(), project.store.retention().await?);
        Ok(Opened { engine: Arc::new(project.engine), store, retention })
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
        let project = project(local).await?;
        let caller = Caller::unlimited("local", project.store.id.clone());
        let active = project.engine.active_runs(&caller).await?.len();
        resources(&project.store, active).await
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
            Service::Server { config, listen } => hosted::serve(&config, listen, json).await?,
            Service::Node { join } => node::serve(join, json).await?,
            Service::Tune { scale, drain } => node::tune(scale, drain, json).await?,
        }
        Ok(0)
    }
}
