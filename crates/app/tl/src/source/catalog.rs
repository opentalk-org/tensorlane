//! Which version of the code an operation came from. The engine names operations by their hash only.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use tl_core::{Error, Hash, Map, Result, invalid};
use tl_engine::{ProjectStore, archived_source};
use tl_graph::{ActorId, ActorSpec, DesiredGraph, OpKind};
use tl_repo::{GitRepository, GitVfs};
use tl_run::GitRevision;

use super::{Tree, Version, blocking, repository};

/// Versions whose trees stay known in this process.
const VERSIONS: usize = 32;
/// Failed runs that a retry may continue, newest first.
const FAILURES: usize = 64;

/// The versions that this process has seen, and the repository to find others in.
pub struct Catalog {
    /// A checkout, or a bare repository.
    root: PathBuf,
    store: ProjectStore,
    known: Mutex<Known>,
}

#[derive(Default)]
struct Known {
    /// The newest last.
    versions: VecDeque<Entry>,
    runs: VecDeque<(String, Arc<Tree>)>,
}

struct Entry {
    operations: tl_core::Set<Hash>,
    actors: Map<ActorId, ActorSpec>,
    view: Arc<GitVfs>,
    tree: Option<Arc<Tree>>,
}

fn collect(graph: &DesiredGraph, entry: &mut Entry) {
    entry.actors.extend(graph.actors.iter().map(|(id, spec)| (id.clone(), spec.clone())));
    for node in graph.nodes.values() {
        entry.operations.insert(node.op_hash.clone());
        if let OpKind::Loop { body, .. } = &node.kind {
            collect(body, entry);
        }
    }
}

impl Entry {
    fn new(version: &Version) -> Self {
        let mut entry = Self {
            operations: Default::default(),
            actors: Map::new(),
            view: version.view.clone(),
            tree: None,
        };
        collect(&version.compilation.graph, &mut entry);
        entry
    }

    fn tree(&mut self) -> Result<Arc<Tree>> {
        if let Some(tree) = &self.tree {
            return Ok(tree.clone());
        }
        let tree = Arc::new(Tree::create(self.view.clone())?);
        self.tree = Some(tree.clone());
        Ok(tree)
    }
}

impl Known {
    fn add(&mut self, version: &Version) {
        let entry = Entry::new(version);
        // Equal previews may still have other dependencies in place, which the operations then show.
        self.versions
            .retain(|known| known.operations != entry.operations || known.actors.len() != entry.actors.len());
        self.versions.push_back(entry);
        if self.versions.len() > VERSIONS {
            self.versions.pop_front();
        }
    }

    fn operation(&mut self, hash: &str) -> Option<Result<Arc<Tree>>> {
        let known = self.versions.iter_mut().rev().find(|known| known.operations.contains(hash));
        known.map(Entry::tree)
    }

    fn actor(&mut self, id: &str) -> Option<Result<(ActorSpec, Arc<Tree>)>> {
        let (entry, spec) = self.versions.iter_mut().rev().find_map(|known| {
            let spec = known.actors.get(id)?.clone();
            Some((known, spec))
        })?;
        Some(entry.tree().map(|tree| (spec, tree)))
    }

    fn of_run(&self, run: &str) -> Option<Arc<Tree>> {
        self.runs.iter().find(|(known, _)| known == run).map(|(_, tree)| tree.clone())
    }

    fn run(&mut self, run: &str, tree: Arc<Tree>) {
        self.runs.push_back((run.to_owned(), tree));
        if self.runs.len() > VERSIONS {
            self.runs.pop_front();
        }
    }
}

impl Catalog {
    pub fn new(root: PathBuf, store: ProjectStore) -> Arc<Self> {
        Arc::new(Self { root, store, known: Mutex::default() })
    }

    pub fn store(&self) -> &ProjectStore {
        &self.store
    }

    /// Remember a version that somebody compiled, so that its runs find their code at once.
    pub fn learn(&self, version: &Version) {
        self.known().add(version);
    }

    fn known(&self) -> std::sync::MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The code of an operation that `run` executes.
    pub async fn operation(self: &Arc<Self>, run: &str, hash: &str) -> Result<Arc<Tree>> {
        if let Some(tree) = self.known().of_run(run) {
            return Ok(tree);
        }
        // Another version may have an equal operation and yet other files beside it, so what the run recorded
        // comes first.
        if let Some(tree) = self.recorded(run).await? {
            self.known().run(run, tree.clone());
            return Ok(tree);
        }
        // This run has replaced dependencies or no source of its own, and only its operation says what it was.
        if let Some(tree) = self.learned(hash).await? {
            return Ok(tree);
        }
        for version in self.candidates().await? {
            let this = self.clone();
            // Old code need not compile with this version of tl.
            let _ = blocking(move || version.compile(&this)).await;
            if let Some(tree) = self.learned(hash).await? {
                return Ok(tree);
            }
        }
        Err(Error::NotFound(format!(
            "no version of the code has the operation {hash}: {}",
            self.root.display()
        )))
    }

    /// The version with this operation, if this process has compiled one.
    async fn learned(self: &Arc<Self>, hash: &str) -> Result<Option<Arc<Tree>>> {
        let (this, op) = (self.clone(), hash.to_owned());
        // Laying out files is quick, and the lock keeps others from doing it twice.
        blocking(move || this.known().operation(&op).transpose()).await
    }

    /// The declaration and the code of an actor.
    pub async fn actor(self: &Arc<Self>, id: &str) -> Result<(ActorSpec, Arc<Tree>)> {
        if let Some(found) = self.known().actor(id) {
            return found;
        }
        let this = self.clone();
        blocking(move || Candidate::Checkout.compile(&this)).await?;
        self.known().actor(id).ok_or_else(|| Error::NotFound(format!("the source defines no actor {id}")))?
    }

    /// The code that a run recorded, from the repository or from the store. `None` if it names none, or one that
    /// nobody can put together again.
    async fn recorded(&self, run: &str) -> Result<Option<Arc<Tree>>> {
        let source = self.store.run_source(run).await?;
        let recorded = source.filter(|git| !git.git_sha.is_empty() && !git.deps_overridden);
        let (root, id) = (self.root.clone(), run.to_owned());
        let known = recorded.as_ref().map(|git| git.git_sha.clone());
        let here = blocking(move || {
            let Ok(repo) = repository(&root) else { return Ok(None) };
            let captured = repo.find_run(&id)?.map(|sha| sha.as_str().to_owned());
            if let (Some(captured), Some(known)) = (&captured, &known)
                && captured != known
            {
                return Err(invalid(format!("run {id} was captured from other source than {known}")));
            }
            let Some(sha) = known.or(captured) else { return Ok(None) };
            let commit = tl_run::Preview::Commit(GitRevision::parse(&sha)?);
            if repo.at_preview(&commit).is_err() {
                // Another repository has it.
                return Ok(None);
            }
            match archived_source(&repo, &sha) {
                Err(Error::PlanStale) => Ok(None),
                view => Tree::create(Arc::new(view?)).map(|tree| Some(Arc::new(tree))),
            }
        });
        if let Some(tree) = here.await? {
            return Ok(Some(tree));
        }
        match recorded {
            Some(git) => super::shared::fetch(&self.store, &git.git_sha).await,
            None => Ok(None),
        }
    }

    /// Versions that a run without its own source may continue, the likeliest first.
    async fn candidates(&self) -> Result<Vec<Candidate>> {
        let mut found = vec![Candidate::Checkout];
        found.extend(self.store.failed_runs(FAILURES).await?.into_iter().map(Candidate::Run));
        Ok(found)
    }
}

enum Candidate {
    Checkout,
    Run(String),
}

impl Candidate {
    fn compile(self, catalog: &Catalog) -> Result<()> {
        let repo: GitRepository = repository(&catalog.root)?;
        let version = match self {
            Self::Checkout if repo.bare() => return Ok(()),
            Self::Checkout => Version::checkout(&repo)?,
            Self::Run(run) => match repo.find_run(&run)? {
                Some(sha) => Version::archived(&repo, sha.as_str())?,
                None => return Ok(()),
            },
        };
        catalog.learn(&version);
        Ok(())
    }
}
