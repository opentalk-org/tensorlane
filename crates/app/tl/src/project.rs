//! Everything that is open for one project: its store, a worker for it, and the engine over both.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tl_cli::CheckoutArchive;
use tl_core::Result;
use tl_engine::{
    EngineConfig, GitArchive, InputPlace, LocalEngine, ProjectStore, RunArchive, StoreUse, input_files,
};
use tl_mesh::{LocalRunOwner, PeerMesh};
use tl_repo::GitRepository;
use tl_worker::HostCapacity;

use crate::executor::{Executor, usable_gpus};
use crate::paths::Scratch;
use crate::source::{Catalog, Compiled, ProjectSources};
use crate::store::Remotes;

/// The part of a cluster that this process is for one store.
#[derive(Clone)]
pub struct Member {
    pub peer: String,
    pub mesh: Arc<PeerMesh>,
    /// Drives the runs that start here.
    pub owner: Arc<LocalRunOwner>,
}

/// What a project may do in this process.
pub struct Setup {
    /// Files outside the store and the checkout that pipelines may read.
    pub inputs: Vec<InputPlace>,
    /// Whether code of the project runs here. Without it, only other peers compute.
    pub compute: bool,
    pub member: Option<Member>,
    pub remotes: Remotes,
}

impl Setup {
    /// The project at `root` of this machine alone, with the inputs that the environment names.
    pub fn local(root: &Path) -> Result<Self> {
        let remotes = Remotes::Local { root: root.to_owned(), login: None };
        Ok(Self { inputs: crate::store::inputs()?, compute: true, member: None, remotes })
    }
}

pub struct Project {
    /// The checkout or bare repository with the code. A node has none.
    pub root: PathBuf,
    pub store: ProjectStore,
    pub engine: LocalEngine,
    pub executor: Arc<Executor>,
    pub catalog: Arc<Catalog>,
    /// What all requests have compiled of its code.
    compiled: Arc<Compiled>,
    /// Whether code of the project runs here, its build scripts included.
    compute: bool,
    /// Its part of a cluster.
    pub member: Option<Member>,
}

impl Project {
    pub fn open(root: &Path, store: ProjectStore, setup: Setup) -> Result<Self> {
        let Setup { mut inputs, compute, member, remotes } = setup;
        let hosted = matches!(remotes, Remotes::Hosted);
        let scratch = Scratch::new()?;
        let capacity = HostCapacity::sample(scratch.path(), usable_gpus())?;
        let bare = GitRepository::open(root).is_ok_and(|repo| repo.bare());
        // A bare repository has no files that a pipeline could read, and those of a server belong to whoever runs it.
        if !bare && !hosted {
            inputs.insert(0, InputPlace::Project(root.to_owned()));
        }
        let stores = store.stores(StoreUse {
            free: capacity.budget.disk_bytes,
            mesh: member.as_ref().map(|member| member.mesh.clone()),
            inputs: input_files(&inputs, &store.place)?,
            scratch: scratch.path().join("engine"),
        })?;
        let config = EngineConfig {
            store_id: store.id.clone(),
            refs_backend: store.backend,
            local_socket_dir: scratch.path().join("sockets"),
        };
        let archive: Arc<dyn RunArchive> =
            if bare { Arc::new(GitArchive::new(root)) } else { Arc::new(CheckoutArchive::new(root)) };
        let catalog = Catalog::new(root.to_owned(), store.clone());
        let executor =
            Arc::new(Executor::new(&stores, catalog.clone(), scratch, &capacity, member.as_ref(), compute)?);
        let units = (capacity.budget.cpu_millis / 1000).max(1) as usize;
        let mut builder = LocalEngine::builder(config, stores, executor.clone())
            .remotes(Arc::new(remotes))
            .refs_opener(Arc::new(store.clone()))
            .archive(archive)
            .mirrors(store.place.origins())
            .hosted(hosted)
            .parallelism(units);
        if let Some(Member { mesh, owner, .. }) = &member {
            builder = builder.cluster(mesh.clone(), owner.clone());
        }
        let engine = builder.build()?;
        let (root, compiled) = (root.to_owned(), Arc::default());
        Ok(Self { root, store, engine, executor, catalog, compiled, compute, member })
    }

    pub fn sources(&self) -> ProjectSources {
        let shared = self.member.is_some().then(|| self.store.clone());
        let (catalog, compiled) = (self.catalog.clone(), self.compiled.clone());
        ProjectSources::new(self.root.clone(), self.engine.clone(), catalog, compiled, shared, self.compute)
    }
}
