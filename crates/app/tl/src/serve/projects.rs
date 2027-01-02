//! The projects of `tl server`: those of its configuration, and those that it finds or makes in its storage.
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use futures_util::future::{join_all, try_join_all};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_engine::{Place, ProjectStore};
use tl_run::StoreId;
use tl_server::ProjectCatalog;
use tokio::sync::{RwLock, RwLockReadGuard};

use super::cluster::Clusters;
use super::config::{Config, ProjectConfig, check_name};
use super::hosted::{Clustered, cluster, source, store};
use super::offer;
use crate::extension::HostOperations;
use crate::project::{Project, Setup};
use crate::source::Siblings;
use crate::store::Remotes;

/// A project that this server has open.
struct Opened {
    project: Arc<Project>,
    branch: String,
    member: Option<Clustered>,
}

impl Opened {
    /// Stop its work, which others take over once they know, and leave its cluster.
    async fn stop(self) -> Result<()> {
        let Some(member) = self.member else {
            self.project.executor.worker.stop().await;
            return Ok(());
        };
        member.joined.stop().await;
        member.joined.leave().await
    }
}

#[derive(Default)]
struct Stores {
    opened: Map<String, Opened>,
    /// Stores that are about to be among those.
    opening: Set<StoreId>,
}

/// The right to open a store. It ends with this, and the store then is open or free again.
struct Opening<'a> {
    of: &'a Projects,
    store: StoreId,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        self.of.known().opening.remove(&self.store);
    }
}

pub struct Projects {
    config: Config,
    /// Where the peers of this server listen, if its projects have clusters.
    peers: Option<SocketAddr>,
    clusters: Arc<Clusters>,
    /// Shared by all replicas, as far as it is in a bucket.
    control: ProjectStore,
    siblings: Arc<Siblings>,
    stores: Mutex<Stores>,
    /// Whoever opens a project reads it, so that none is left open when the server stops.
    running: RwLock<bool>,
}

/// Proof that the server does not stop meanwhile. Nobody takes a second one, which could wait for a stop that waits for
/// the first.
type Running<'a> = RwLockReadGuard<'a, bool>;

fn place(bucket: Option<&str>) -> String {
    bucket.map_or_else(|| "the disk of the server".into(), |bucket| format!("[bucket.{bucket}]"))
}

impl Projects {
    pub fn new(
        config: Config,
        peers: Option<SocketAddr>,
        clusters: Arc<Clusters>,
        control: ProjectStore,
    ) -> Arc<Self> {
        let (siblings, stores) = (Siblings::new(Vec::new()), Mutex::default());
        Arc::new(Self { config, peers, clusters, control, siblings, stores, running: RwLock::new(true) })
    }

    fn known(&self) -> MutexGuard<'_, Stores> {
        self.stores.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn running(&self) -> Result<Running<'_>> {
        let running = self.running.read().await;
        if *running { Ok(running) } else { Err(runtime("the server is stopping")) }
    }

    /// Open the projects that the configuration names.
    pub async fn configured(&self) -> Result<Vec<tl_server::Project>> {
        let running = self.running().await?;
        // All code is there before the first store opens.
        let named = &self.config.project;
        for (name, entry) in named {
            self.own(name, entry)?;
        }
        let roots: Vec<_> =
            named.iter().map(|(name, entry)| source(&self.config, name, entry)).collect::<Result<_>>()?;
        let mut offered = Vec::with_capacity(roots.len());
        for ((name, entry), root) in named.iter().zip(roots) {
            offered.push(self.open(&running, name, entry, &root).await?);
        }
        Ok(offered)
    }

    /// Those that are open now, each with its usual branch.
    pub fn opened(&self) -> Map<String, (Arc<Project>, String)> {
        let stores = self.known();
        let opened = stores.opened.iter();
        opened.map(|(name, it)| (name.clone(), (it.project.clone(), it.branch.clone()))).collect()
    }

    /// Two names never get the same store, whose tokens they would then share as well.
    fn opening(&self, name: &str, store: &StoreId) -> Result<Opening<'_>> {
        let mut stores = self.known();
        let open = stores.opened.values().any(|it| it.project.store.id == *store);
        if open || !stores.opening.insert(store.clone()) {
            return Err(invalid(format!("{name} has the store of another project")));
        }
        Ok(Opening { of: self, store: store.clone() })
    }

    async fn open(
        &self,
        _running: &Running<'_>,
        name: &str,
        entry: &ProjectConfig,
        root: &Path,
    ) -> Result<tl_server::Project> {
        let (store, inputs) = (store(&self.config, name, entry).await?, self.config.inputs(entry)?);
        let _opening = self.opening(name, &store.id)?;
        let branch = entry.branch.clone().unwrap_or_else(|| "main".into());
        let (opened, cluster) = if let Some(peers) = self.peers {
            let (member, cluster) = cluster(root, store, peers, inputs, &self.config).await?;
            let project = member.joined.project.clone();
            (Opened { project, branch, member: Some(member) }, Some(cluster))
        } else {
            let compute = self.config.compute;
            let setup = Setup { inputs, compute, member: None, remotes: Remotes::Hosted };
            let project = Arc::new(Project::open(root, store, setup)?);
            (Opened { project, branch, member: None }, None)
        };
        let extension = HostOperations::new(opened.project.clone(), name.to_owned(), true);
        let offered = match offer(extension, opened.branch.clone(), self.siblings.clone()) {
            Ok(offered) => offered,
            Err(error) => {
                if let Err(left) = opened.stop().await {
                    eprintln!("cannot leave the cluster of {name}: {left}");
                }
                return Err(error);
            }
        };
        if let Some(cluster) = cluster {
            self.clusters.add(name, cluster);
        }
        self.siblings.add(name, root);
        self.known().opened.insert(name.to_owned(), opened);
        Ok(offered)
    }

    /// The store that the project has on this machine. Fails if a link stands for what the server keeps of it. The code
    /// that an entry names may be anywhere.
    fn own(&self, name: &str, entry: &ProjectConfig) -> Result<Option<StoreId>> {
        let code = self.config.repository(name);
        if entry.source.is_none() && code.is_symlink() {
            return Err(invalid(format!("a repository is no symbolic link: {}", code.display())));
        }
        Place::in_dir(&self.config.stores().join(name)).map_err(|error| invalid(error.to_string()))
    }

    /// Everywhere that a project of this name is, with its store. What is wrong with the project itself is an invalid
    /// definition, and any other error is one of the storage.
    async fn located(&self, name: &str) -> Result<Vec<(Option<&str>, StoreId)>> {
        let own = self.own(name, &ProjectConfig::default())?;
        let stored = self.config.project_buckets().map(|bucket| async move {
            let place = self.config.place(name, &ProjectConfig::unnamed(Some(bucket)))?;
            Ok::<_, Error>(place.stored().await?.map(|store| (Some(bucket), store)))
        });
        let stored = try_join_all(stored).await?;
        Ok(own.map(|store| (None, store)).into_iter().chain(stored.into_iter().flatten()).collect())
    }

    /// Record where the project goes before it is there. Servers that share the record then never make it in two places.
    async fn reserve(&self, name: &str, bucket: Option<&str>) -> Result<()> {
        let (key, wanted) = (format!("projects/{name}"), bucket.unwrap_or_default());
        let mut record = self.control.document(&key).await?;
        // A bucket that is gone from the configuration holds nothing back.
        let holds = |at: &[u8]| at.is_empty() || self.config.project_buckets().any(|it| it.as_bytes() == at);
        if !record.body.as_ref().is_some_and(|at| holds(at)) {
            let body = wanted.as_bytes().to_vec().into();
            // Another server may be faster. Whatever is there afterwards counts.
            self.control.swap_document(&key, record.version.as_deref(), body).await?;
            record = self.control.document(&key).await?;
        }
        let at = record.body.ok_or_else(|| runtime("the record of a new project is gone"))?;
        if at == wanted.as_bytes() {
            return Ok(());
        }
        let at = String::from_utf8_lossy(&at);
        let at = place(Some(&*at).filter(|at| !at.is_empty()));
        Err(invalid(format!(
            "somebody already chose {at} for a project {name}, so it can only be made there"
        )))
    }

    /// Stop all projects at once. Nothing opens any more.
    pub async fn stop(&self) -> Result<()> {
        *self.running.write().await = false;
        let opened = std::mem::take(&mut self.known().opened);
        join_all(opened.into_values().map(Opened::stop)).await.into_iter().collect()
    }
}

#[async_trait]
impl ProjectCatalog for Projects {
    async fn create(&self, name: &str, bucket: Option<&str>) -> Result<(tl_server::Project, Option<String>)> {
        check_name(name)?;
        let running = self.running().await?;
        let bucket = bucket.or(self.config.default_bucket.as_deref());
        if let Some(bucket) = bucket {
            let known = self.config.bucket.get(bucket);
            if !known
                .ok_or_else(|| invalid(format!("there is no [bucket.{bucket}]")))?
                .projects
                .unwrap_or_default()
            {
                return Err(invalid(format!(
                    "[bucket.{bucket}] holds no projects, it lacks projects = true"
                )));
            }
        }
        let taken = |at| invalid(format!("there already is a project {name} in {}", place(at)));
        if let Some((at, _)) = self.located(name).await?.first() {
            return Err(taken(*at));
        }
        self.reserve(name, bucket).await?;
        let entry = ProjectConfig::unnamed(bucket);
        let at = self.config.place(name, &entry)?;
        at.follow().await?;
        // Another server may have been faster.
        if !at.claim().await? {
            return Err(taken(bucket));
        }
        let root = source(&self.config, name, &entry)?;
        Ok((self.open(&running, name, &entry, &root).await?, bucket.map(str::to_owned)))
    }

    async fn names(&self) -> Result<Set<String>> {
        let mut names = Set::new();
        match std::fs::read_dir(self.config.stores()) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.map_err(runtime)?;
                    // One with a broken header is a project that does not open.
                    if !matches!(Place::in_dir(&entry.path()), Ok(None)) {
                        names.extend(entry.file_name().into_string().ok());
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(runtime(error)),
        }
        let stored = self.config.project_buckets().map(|name| async move {
            let names = self.config.bucket(name)?.names().await;
            names.map_err(|error| runtime(format!("[bucket.{name}]: {error}")))
        });
        names.extend(try_join_all(stored).await?.into_iter().flatten());
        names.retain(|name| check_name(name).is_ok());
        Ok(names)
    }

    async fn find(&self, name: &str, wanted: Option<&StoreId>) -> Result<Option<tl_server::Project>> {
        if check_name(name).is_err() {
            return Ok(None);
        }
        let running = self.running().await?;
        let found = match self.located(name).await {
            // Whoever asks for a store does not hear that there is a project without it.
            Err(Error::Definition(_)) if wanted.is_some() => return Ok(None),
            found => found?,
        };
        if wanted.is_some_and(|wanted| found.iter().all(|(_, store)| store != wanted)) {
            return Ok(None);
        }
        let bucket = match found.as_slice() {
            [] => return Ok(None),
            [(bucket, _)] => *bucket,
            several => {
                let places: Vec<_> = several.iter().map(|(bucket, _)| place(*bucket)).collect();
                return Err(invalid(format!(
                    "{name} is in several places: {}. Say in [project.{name}] which bucket it has",
                    places.join(", ")
                )));
            }
        };
        let entry = ProjectConfig::unnamed(bucket);
        self.config.place(name, &entry)?.follow().await?;
        let root = source(&self.config, name, &entry)?;
        self.open(&running, name, &entry, &root).await.map(Some)
    }
}
