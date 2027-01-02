//! The projects that the server has open, and those that its host finds or makes in its storage meanwhile.
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream};
use hyper::Response;
use serde::Deserialize;
use serde_json::{Value, json};
use tl_api::Permission;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_run::StoreId;
use tokio::sync::{Mutex as Turn, OwnedMutexGuard};

use crate::auth::{Ask, Refusal};
use crate::counts::Counts;
use crate::http::{Answer, Body, finish, line};
use crate::lifecycle::Lifecycle;
use crate::neighbours::{Listed, Slot};
use crate::registry::Credential;
use crate::server::Server;
use crate::source::Project;

/// Projects that one request opens at once.
const OPENING: usize = 4;
/// For as long as this, a project that another server made may stay unseen in the list.
const FRESH: Duration = Duration::from_secs(5);

/// What the host has beside the projects that the server started with. Requests are authorized before they get here,
/// and the server asks for one name at a time.
#[async_trait]
pub trait ProjectCatalog: Send + Sync {
    /// Make a project in this bucket, or where new ones usually go, and return the bucket with it. Fails if there is
    /// one of this name anywhere.
    async fn create(&self, name: &str, bucket: Option<&str>) -> Result<(Project, Option<String>)>;
    /// The names of the projects in the storage. Nothing is opened, so some may not open.
    async fn names(&self) -> Result<Set<String>>;
    /// Open a project of the storage, with `store` only if it has that one.
    async fn find(&self, name: &str, store: Option<&StoreId>) -> Result<Option<Project>>;
}

/// A project of this server, and what the server remembers of it.
pub(crate) struct Kept {
    pub slot: Slot,
    /// Whether it takes work, also from those who only want its owner.
    pub life: Arc<Lifecycle>,
    pub counts: Arc<Counts>,
    /// Its collections run one after another here.
    pub collecting: Turn<()>,
}

#[derive(Default)]
struct All {
    named: Map<String, Arc<Kept>>,
    /// The stores that they had when they came.
    stores: Set<StoreId>,
}

/// All projects by name.
#[derive(Default)]
pub(crate) struct Projects {
    all: RwLock<All>,
    /// Names that somebody opens or makes.
    turns: Mutex<Map<String, Arc<Turn<()>>>>,
    /// What the storage had lately.
    names: Turn<Option<(Instant, Arc<Set<String>>)>>,
}

impl Projects {
    pub fn new(projects: Vec<Project>, listed: Vec<Listed>) -> Result<Self> {
        let all = Self::default();
        let open = projects.into_iter().map(|project| Slot::Open(Arc::new(project)));
        for slot in open.chain(listed.into_iter().map(|listed| Slot::Listed(Arc::new(listed)))) {
            all.add(slot)?;
        }
        Ok(all)
    }

    pub fn get(&self, name: &str) -> Option<Arc<Kept>> {
        self.all.read().unwrap_or_else(PoisonError::into_inner).named.get(name).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Kept>> {
        self.all.read().unwrap_or_else(PoisonError::into_inner).named.values().cloned().collect()
    }

    /// No two may share a name, or a store, whose tokens they would then share as well.
    fn add(&self, slot: Slot) -> Result<Arc<Kept>> {
        let name = slot.name().to_owned();
        // The list of projects has one of these routes, and clients resolve the others to something else.
        if name.is_empty() || matches!(name.as_str(), "projects" | "." | "..") {
            return Err(invalid(format!("{name:?} cannot name a project")));
        }
        let store = slot.store();
        let mut all = self.all.write().unwrap_or_else(PoisonError::into_inner);
        if store.as_ref().is_some_and(|store| all.stores.contains(store)) {
            return Err(invalid(format!("{name} has the store of another project")));
        }
        if all.named.contains_key(&name) {
            return Err(invalid(format!("two projects have the name {name}")));
        }
        all.stores.extend(store);
        let (life, counts, collecting) = Default::default();
        let new = Arc::new(Kept { slot, life, counts, collecting });
        all.named.insert(name, new.clone());
        Ok(new)
    }

    /// The names in the storage. Requests at the same time share one look, and so do the letters of a search.
    async fn names(&self, catalog: &dyn ProjectCatalog) -> Result<Arc<Set<String>>> {
        let mut known = self.names.lock().await;
        if let Some((read, names)) = &*known
            && read.elapsed() < FRESH
        {
            return Ok(names.clone());
        }
        let names = Arc::new(catalog.names().await?);
        *known = Some((Instant::now(), names.clone()));
        Ok(names)
    }

    /// Wait until nobody else opens or makes a project of this name.
    async fn turn(&self, name: &str) -> OwnedMutexGuard<()> {
        let turn = {
            let mut turns = self.turns.lock().unwrap_or_else(PoisonError::into_inner);
            turns.retain(|_, turn| Arc::strong_count(turn) > 1);
            turns.entry(name.to_owned()).or_default().clone()
        };
        turn.lock_owned().await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    name: String,
    bucket: Option<String>,
}

/// Whether the sender may make projects. A token of one project has nothing to say about others, and a visitor has no
/// token at all.
fn may_create(credential: &Credential) -> Result<()> {
    if !credential.operator() {
        let why = if credential.visitor { "a visitor" } else { "a token for one project" };
        return Err(Error::PermissionDenied(format!("{why} cannot make projects")));
    }
    Ask::Whole(&[Permission::Storage]).check(&credential.access)
}

/// An error of the host, which may be about a project or a bucket that is none of theirs.
fn told(credential: &Credential, error: Error) -> Error {
    if credential.operator() {
        return error;
    }
    eprintln!("cannot open a project for {}: {error}", credential.principal);
    runtime("the storage of this server cannot be read")
}

impl Server {
    /// The project of this name for a sender who has it. One that only the storage has opens now.
    pub(crate) async fn reach(
        self: &Arc<Self>,
        name: &str,
        credential: &Credential,
    ) -> Result<Option<Arc<Kept>>> {
        let kept = match self.projects.get(name) {
            Some(kept) => Some(kept),
            None => {
                self.load(name, credential.project.clone()).await.map_err(|error| told(credential, error))?
            }
        };
        Ok(kept.filter(|kept| credential.covers(kept.slot.store().as_ref())))
    }

    /// Open a project that only the storage has, if it has one, because the host itself needs it.
    pub async fn open(self: &Arc<Self>, name: &str) -> Result<()> {
        self.load(name, None).await.map(drop)
    }

    async fn load(self: &Arc<Self>, name: &str, store: Option<StoreId>) -> Result<Option<Arc<Kept>>> {
        let Some(catalog) = self.catalog.clone() else { return Ok(None) };
        let (server, name) = (self.clone(), name.to_owned());
        // It goes on without its sender, so that nothing stays half open.
        let opening = tokio::spawn(async move {
            let _turn = server.projects.turn(&name).await;
            if let Some(kept) = server.projects.get(&name) {
                return Ok(Some(kept));
            }
            let found = catalog.find(&name, store.as_ref()).await?;
            found.map(|project| server.projects.add(Slot::Open(Arc::new(project)))).transpose()
        });
        opening.await.map_err(runtime)?
    }

    /// Open what the storage has for this sender and nobody asked for yet. Returns those that do not open, as the list
    /// of projects shows them.
    pub(crate) async fn discover(self: &Arc<Self>, credential: &Credential) -> Result<Vec<Value>> {
        let Some(catalog) = &self.catalog else { return Ok(Vec::new()) };
        let own = |kept: &Arc<Kept>| credential.covers(kept.slot.store().as_ref());
        let complete = credential.project.is_some() && self.projects.all().iter().any(own);
        let reads = credential.access.allow.contains_key(&Permission::Read) && credential.objects.is_none();
        if complete || !reads {
            return Ok(Vec::new());
        }
        let names = self.projects.names(&**catalog).await.map_err(|error| told(credential, error))?;
        let mut names = Set::clone(&names);
        names.retain(|name| self.projects.get(name).is_none());
        let opened = names.into_iter().map(|name| {
            let (server, credential) = (self.clone(), credential.clone());
            async move {
                let error = server.reach(&name, &credential).await.err()?;
                // Nobody else hears about projects that they cannot open.
                credential.operator().then(|| {
                    let overview = json!({ "error": error.to_string() });
                    json!({ "name": name, "branch": null, "state": "failed", "overview": overview })
                })
            }
        });
        Ok(stream::iter(opened).buffered(OPENING).filter_map(std::future::ready).collect().await)
    }

    /// Whether this sender can make projects here.
    pub(crate) fn creates(&self, credential: &Credential) -> bool {
        self.catalog.is_some() && may_create(credential).is_ok()
    }

    /// `POST /v1/projects/create`.
    pub(crate) async fn create(
        self: &Arc<Self>,
        credential: &Credential,
        body: &Bytes,
    ) -> std::result::Result<Response<Body>, Refusal> {
        may_create(credential)?;
        let fixed = || Error::NotFound("the configuration of this server names all its projects".into());
        let catalog = self.catalog.clone().ok_or_else(fixed)?;
        let Create { name, bucket } =
            serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))?;
        let server = self.clone();
        let making = tokio::spawn(async move {
            let _turn = server.projects.turn(&name).await;
            if server.projects.get(&name).is_some() {
                return Err(invalid(format!("there already is a project {name}")));
            }
            let (project, bucket) = catalog.create(&name, bucket.as_deref()).await?;
            let made = json!({ "name": name, "store": project.store, "bucket": bucket });
            server.projects.add(Slot::Open(Arc::new(project)))?;
            *server.projects.names.lock().await = None;
            Ok(made)
        });
        let made = making.await.map_err(runtime)??;
        Ok(finish(Answer::complete(line(&made)?)).await?)
    }
}
