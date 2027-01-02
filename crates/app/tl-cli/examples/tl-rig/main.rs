//! `tl` as the tests start it: the real command line over a real engine and store on disk. Python calls are
//! closures (`Calls::usual`), and services say what they were asked to serve instead of serving it.
use std::{path::Path, process::ExitCode, sync::Arc};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use tl_api::{
    ActorPeer, AppAccess, AppRequest, Health, OpenActor, RemovalPreview, Reply, Resources, Secrets, Source,
    Tokens,
};
use tl_cli::{
    CheckoutArchive, Endpoint, Invocation, LocalHost, LocalProject, Opened, ServerSetup, Service, exit,
};
use tl_core::{Error, Map, Result, Set, runtime};
use tl_engine::{LocalEngine, RemoteOpener, RemoteStore, SecretGrant, SecretGrants};
use tl_objects::Objects;
use tl_refs::ObjectRefs;
use tl_run::{GcPolicy, StoreId};

#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/rig.rs"]
mod rig;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/stores.rs"]
mod stores;
#[allow(dead_code, reason = "the tests of the engine use the rest")]
#[path = "../../../../engine/tl-engine/tests/support/worker.rs"]
mod worker;

struct Rig;

/// Stores of other projects on this disk, as `file:///project`.
struct Files;

#[async_trait]
impl RemoteOpener for Files {
    async fn open(&self, url: &str) -> Result<RemoteStore> {
        let root = url.strip_prefix("file://").ok_or_else(|| Error::NotFound(url.into()))?;
        let objects = rig::objects(&Path::new(root).join(".tensorlane"));
        Ok(RemoteStore { refs: Arc::new(ObjectRefs::new(objects.clone())), objects, store_id: None })
    }
}

/// A small JSON file of the store.
fn read<T: serde::de::DeserializeOwned + Default>(project: &LocalProject, name: &str) -> Result<T> {
    match std::fs::read(project.store.join(name)) {
        Ok(text) => serde_json::from_slice(&text).map_err(runtime),
        Err(_) => Ok(T::default()),
    }
}

fn write(project: &LocalProject, name: &str, value: &impl serde::Serialize) -> Result<()> {
    std::fs::create_dir_all(&project.store).map_err(runtime)?;
    std::fs::write(project.store.join(name), serde_json::to_vec(value).map_err(runtime)?).map_err(runtime)
}

#[async_trait]
impl LocalHost for Rig {
    async fn open(&self, project: &LocalProject) -> Result<Opened> {
        let dir = &project.store;
        std::fs::create_dir_all(dir.join("code")).map_err(runtime)?;
        let objects = rig::objects(dir);
        let refs = Arc::new(ObjectRefs::new(objects.clone()));
        let opened = rig::stores(dir, objects.clone(), refs, None);
        let calls = worker::Calls::usual();
        // Long enough to be seen running.
        calls.set("slow", |x| {
            std::thread::sleep(std::time::Duration::from_millis(x.unsigned_abs()));
            Ok(vec![x])
        });
        calls
            .set("picky", |x| if x < 0 { Err(Error::Call(format!("cannot take {x}"))) } else { Ok(vec![x]) });
        // Nobody asks when it starts, but it would fail without a listener.
        std::mem::forget(calls.hang("never"));
        let worker = Arc::new(worker::Worker::new("local", &opened, &calls, dir));
        let second: Arc<dyn Objects> = rig::objects(&dir.join("second"));
        let engine = LocalEngine::builder(rig::engine_config(), opened, worker)
            .remotes(Arc::new(Files))
            .refs_opener(Arc::new(stores::Backends::between(objects, second)))
            .archive(Arc::new(CheckoutArchive::new(&project.root)))
            .build()?;
        let retention = read::<Option<GcPolicy>>(project, "retention.json")?.unwrap_or_default();
        Ok(Opened { engine: Arc::new(engine), store: StoreId("store".into()), retention })
    }

    async fn open_existing(&self, root: &Path, address: &str, _: Option<&Endpoint>) -> Result<Opened> {
        let store = address.strip_prefix("file://").map(|dir| Path::new(dir).join(".tensorlane"));
        let missing = || Error::NotFound(format!("there is no store at {address}"));
        let store = store.filter(|dir| dir.is_dir()).ok_or_else(missing)?;
        self.open(&LocalProject::new(root, store, "main".into())).await
    }

    async fn grants(&self, project: &LocalProject, names: Set<String>) -> Result<SecretGrants> {
        let mut known: Map<String, String> = read(project, "secrets.json")?;
        for name in &names {
            eprintln!("asked for {name}");
            // Stands for a vault that does not answer.
            if known.get(name).is_some_and(|value| value == "hangs") {
                std::future::pending::<()>().await;
            }
        }
        let grant = |name: String| {
            let value = known.remove(&name)?;
            // Stands for one that was sealed with another key. It is still listed.
            if value == "sealed" {
                return Some(Err(Error::PermissionDenied(format!("the secret {name} does not open"))));
            }
            Some(Ok((name, SecretGrant::new(value, tl_core::digest("rig", ["1"])))))
        };
        names.into_iter().filter_map(grant).collect()
    }

    async fn secrets(&self, project: &LocalProject, request: Secrets) -> Result<Vec<String>> {
        let mut known: Map<String, String> = read(project, "secrets.json")?;
        match request {
            Secrets::Set { name, value } => drop(known.insert(name, value)),
            Secrets::Remove { name } => drop(known.remove(&name)),
            Secrets::List | Secrets::Get { .. } => {}
        }
        write(project, "secrets.json", &known)?;
        Ok(known.into_keys().collect())
    }

    async fn tokens(&self, _: &LocalProject, _: Tokens) -> Result<Reply> {
        Ok(Reply::Tokens(Vec::new()))
    }

    async fn set_retention(&self, project: &LocalProject, policy: &GcPolicy) -> Result<()> {
        write(project, "retention.json", policy)
    }

    async fn resources(&self, _: &LocalProject) -> Result<Resources> {
        let store = StoreId("store".into());
        Ok(Resources {
            recovery: None,
            nodes: Map::new(),
            health: Health { store, owner_term: 0, active_queries: 0, active_runs: 0 },
            execution_slots: 1,
            available_slots: 1,
            query_slots: 1,
            available_queries: 1,
        })
    }

    async fn endpoint(&self, project: &LocalProject) -> Result<Endpoint> {
        let url = format!("unix:{}/api.sock", project.store.display());
        Ok(Endpoint { url, project: Some(project.name.clone()), ..Endpoint::default() })
    }

    async fn attach_app(
        &self,
        project: &LocalProject,
        request: AppRequest,
    ) -> Result<(AppAccess, BoxFuture<'static, ()>)> {
        write(project, "gateways.json", &request.gateways)?;
        let url = format!("unix:{}/api.sock", project.store.display());
        let access = AppAccess { url, project: project.name.clone(), token: format!("for-{}", request.name) };
        Ok((access, Box::pin(std::future::pending())))
    }

    async fn open_actor(
        &self,
        _: &LocalProject,
        request: OpenActor<Source>,
    ) -> Result<(ActorPeer, BoxFuture<'static, Result<()>>)> {
        let ticket = format!("{} {} {}", request.name, request.lifetime, request.resume == Some(true));
        let peer = ActorPeer { address: "/run/rig.sock".into(), ticket, route: None };
        Ok((peer, Box::pin(std::future::pending())))
    }

    async fn preview_removal(&self, project: &LocalProject) -> Result<Option<RemovalPreview>> {
        Ok(project.store.is_dir().then(|| RemovalPreview {
            project: project.name.clone(),
            store: project.store.display().to_string(),
            store_id: "store".into(),
            bytes: 1,
            files: 1,
            runs: 1,
            branches: 1,
            commits: 1,
            live: false,
            active_runs: Vec::new(),
            active_count: 0,
            consumers: Vec::new(),
            bucket: None,
            token: "seen".into(),
        }))
    }

    async fn remove(&self, project: &LocalProject, preview: &RemovalPreview) -> Result<()> {
        assert_eq!(preview.token, "seen");
        std::fs::remove_dir_all(&project.store).map_err(runtime)
    }

    async fn serve(&self, service: Service, _: bool) -> Result<u8> {
        println!(
            "{}",
            match service {
                Service::Workbench { projects, scan, listen, view, .. } => {
                    let names: Vec<_> = projects.into_iter().map(|project| project.name).collect();
                    format!("workbench {names:?} scan={} {listen} view={view:?}", scan.is_some())
                }
                Service::Server { setup: ServerSetup::Config(path), listen } => {
                    format!("server {} {listen:?}", path.display())
                }
                Service::Server { setup: ServerSetup::Root(root), listen } => {
                    format!("server root={} {listen:?}", root.display())
                }
                Service::Node { join } => format!("node {join:?} {}", join.token.is_some()),
                Service::Tune { scale, drain } => format!("tune {scale:?} {drain}"),
            }
        );
        Ok(0)
    }
}

fn main() -> ExitCode {
    let invocation = Invocation::parse();
    let json = invocation.json;
    exit(invocation.execute(Arc::new(Rig)), json)
}
