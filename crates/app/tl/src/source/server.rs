//! The code of a project for `tl-server`: a checkout as it is now, or a bare repository that somebody pushes to.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use async_trait::async_trait;
use tempfile::TempDir;
use tl_api::{SchemaApp, Source};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_engine::{Engine, LocalEngine, ProjectStore};
use tl_graph::Compilation;
use tl_leaf::ActorMethod;
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::{Caller, GitRevision, GitRun, Preview, StoreId};
use tl_server::{Dependency, Frozen, Held, Method, Preset, Sources};
use tokio::sync::OnceCell;

use super::compiled::Key;
use super::shared::publish;
use super::{Catalog, Compiled, Siblings, Tree, Version, blocking, mount, overrides, repository};
use crate::build::rust;

/// Sources that a bare repository keeps for requests which name them later.
pub const STAGED: usize = 256;

pub struct ProjectSources {
    root: PathBuf,
    store: StoreId,
    engine: LocalEngine,
    catalog: Arc<Catalog>,
    /// Where peers read the code from, in a cluster.
    shared: Option<ProjectStore>,
    /// Whether code of the project runs here, its build scripts included.
    compute: bool,
    /// Projects that this one may depend on.
    siblings: Arc<Siblings>,
    /// What other requests for this project have compiled.
    compiled: Arc<Compiled>,
}

impl ProjectSources {
    pub fn new(
        root: PathBuf,
        engine: LocalEngine,
        catalog: Arc<Catalog>,
        compiled: Arc<Compiled>,
        shared: Option<ProjectStore>,
        compute: bool,
    ) -> Self {
        let store = engine.config().store_id.clone();
        Self { root, store, engine, catalog, shared, compute, siblings: Arc::default(), compiled }
    }

    /// The same code beside other projects.
    pub fn beside(self, siblings: Arc<Siblings>) -> Self {
        Self { siblings, ..self }
    }

    /// The source of a version in the store.
    async fn recorded(&self, commit: &str) -> Result<String> {
        let caller = Caller::unlimited("source", self.store.clone());
        let entry = self.engine.log(&caller, commit, 1).await?.into_iter().next();
        let sha = entry.map(|entry| entry.git_sha).filter(|sha| !sha.is_empty());
        sha.ok_or_else(|| Error::NotFound(format!("version {commit} has no source of its own")))
    }

    /// The newest commit of a bare repository. A checkout has files of its own instead.
    async fn current(&self, branch: &str) -> Result<Option<GitRevision>> {
        let (root, branch) = (self.root.clone(), branch.to_owned());
        blocking(move || repository(&root)?.bare().then(|| pushed(&root, &branch)).transpose()).await
    }

    /// The dependencies of a commit, or without one those of a checkout as it is.
    pub async fn pins(&self, sha: Option<GitRevision>, visible: &Set<String>) -> Result<Vec<Dependency>> {
        let (root, siblings, visible) = (self.root.clone(), self.siblings.clone(), visible.clone());
        blocking(move || {
            let Some(sha) = sha else { return siblings.of_checkout(&root, &visible) };
            let repo = repository(&root)?;
            let view = repo.at_preview(&repo.run_source("", sha.as_str())?)?;
            let (manifest, lock) = tl_lang::project_pins(&view, false)?;
            siblings.describe(&repo, manifest, &lock, &Map::new(), &visible)
        })
        .await
    }

    /// The code of a commit, or without one that of a checkout, as if `tl.local.toml` put another project in place of
    /// `aliases`. That project has the code `new`.
    pub async fn replacing(
        &self,
        sha: Option<GitRevision>,
        aliases: &[String],
        project: &str,
        new: &Preview,
    ) -> Result<Frozen> {
        let other = self.siblings.root(project).cloned();
        let other = other.ok_or_else(|| Error::NotFound(format!("no project {project}")))?;
        let checkouts: Map<_, _> = aliases.iter().map(|alias| (alias.clone(), other.clone())).collect();
        let replaced = aliases.iter().map(|alias| (alias.clone(), new.clone())).collect();
        let (root, catalog, shared) = (self.root.clone(), self.catalog.clone(), self.shared.clone());
        let (new, compute) = (new.clone(), self.compute);
        blocking(move || {
            let (upstream, repo) = (repository(&other)?, repository(&root)?);
            // Without a checkout there is only what somebody pushed.
            let (repo, archive) = match upstream.bare() {
                true => (repo, Some(archive(&upstream, &new)?)),
                false => (repo.overriding(&checkouts)?, None),
            };
            let archive = archive.as_ref().map(|dir| dir.path());
            let read = match sha {
                Some(sha) => commit(&repo, sha.as_str(), &replaced, archive)?,
                None => checkout(&repo, &replaced, archive)?,
            };
            compile(&root, read, &catalog, shared, compute)
        })
        .await
    }
}

/// Runs name a commit, so nobody sends changes that have none.
pub fn uncommitted() -> Error {
    invalid("this server takes no uncommitted code, push a commit instead")
}

/// The commit that a bare repository has for a data branch: the Git branch of that name, or its default one.
fn pushed(root: &Path, branch: &str) -> Result<GitRevision> {
    for name in [&*format!("heads/{branch}"), "HEAD"] {
        let mut git = tl_repo::tool_command("git");
        git.arg("-C").arg(root).args(["rev-parse", "--verify", "--quiet", "--end-of-options"]);
        let found = git.arg(format!("{name}^{{commit}}")).stdin(Stdio::null()).output().map_err(runtime)?;
        if found.status.success() {
            return GitRevision::parse(String::from_utf8_lossy(&found.stdout).trim());
        }
    }
    Err(Error::NotFound(format!("the server has no code yet, push it to {}", root.display())))
}

/// A directory in which `mount` finds a commit of a bare repository. It only links to that repository, and nothing
/// needs it once the code is mounted.
fn archive(upstream: &GitRepository, new: &Preview) -> Result<TempDir> {
    let Preview::Commit(_) = new else {
        return Err(invalid("a repository without a checkout has no uncommitted code"));
    };
    // As if somebody had sent it, which has to happen once for each commit.
    if upstream.stage_source(new, None)?.is_some() {
        upstream.stage_source(new, Some(upstream.pack_source(new)?))?;
        upstream.prune_staged(STAGED)?;
    }
    let dir = tempfile::tempdir().map_err(runtime)?;
    std::os::unix::fs::symlink(upstream.root(), dir.path().join("overrides")).map_err(runtime)?;
    Ok(dir)
}

/// Code that was read, before anybody keeps it.
struct Read {
    view: GitVfs,
    preview: Preview,
    edited: bool,
    git: GitRun,
    /// Changes of a checkout that no commit has.
    edit: Option<Arc<GitVfs>>,
}

/// Read a checkout as it is, but with the dependencies `replaced`, which `archive` has if they are in no checkout.
fn checkout(repo: &GitRepository, replaced: &Map<String, Preview>, archive: Option<&Path>) -> Result<Read> {
    let view = repo.working_tree(&Map::new())?;
    let (preview, mut replacing) = (view.preview(), overrides(repo, &view)?);
    // All that replaces something is either in checkouts or in the archive.
    if archive.is_some() && replacing.keys().any(|alias| !replaced.contains_key(alias)) {
        return Err(invalid("tl.local.toml replaces other dependencies, so this needs a checkout of each"));
    }
    replacing.extend(replaced.clone());
    let edited = matches!(preview, Preview::Tree(_)) || !replacing.is_empty();
    if !replacing.is_empty() {
        // No commit could name these dependencies, so the run has no source that anybody could compile again.
        let git = GitRun { dirty_worktree: true, deps_overridden: true, ..GitRun::default() };
        return Ok(Read { view: mount(repo, view, &replacing, archive)?, preview, edited, git, edit: None });
    }
    let edit = repo.assign_edit(repo.root(), &preview)?;
    let view = mount(repo, repo.at_preview(&preview)?, &Map::new(), None)?;
    Ok(Read { view, preview, edited, git: GitRun::default(), edit: Some(Arc::new(edit)) })
}

/// A commit as it was, perhaps with other dependencies.
fn commit(
    repo: &GitRepository,
    sha: &str,
    replaced: &Map<String, Preview>,
    archive: Option<&Path>,
) -> Result<Read> {
    let source = repo.run_source("", sha)?;
    let view = mount(repo, repo.at_preview(&source)?, replaced, archive)?;
    let git = GitRun {
        git_sha: if replaced.is_empty() { sha.to_owned() } else { String::new() },
        dirty_worktree: matches!(source, Preview::Tree(_)),
        deps_overridden: !replaced.is_empty(),
        ..GitRun::default()
    };
    let edited = git.dirty_worktree || git.deps_overridden;
    Ok(Read { view, preview: Preview::Commit(GitRevision::parse(sha)?), edited, git, edit: None })
}

/// Keeps code for a run: changes that no commit has under a ref of their own, and all of it in the store if other
/// peers compute.
struct Keeper {
    root: PathBuf,
    git: GitRun,
    edit: Option<Arc<GitVfs>>,
    shared: Option<ProjectStore>,
    kept: OnceCell<GitRun>,
    view: Arc<GitVfs>,
    compilation: Arc<Compilation>,
    /// Whether this process may build the code.
    compute: bool,
}

#[async_trait]
impl Held for Keeper {
    async fn keep(&self) -> Result<GitRun> {
        let keep = || async {
            let git = match self.edit.clone() {
                None => self.git.clone(),
                Some(edit) => {
                    let root = self.root.clone();
                    let kept = blocking(move || repository(&root)?.capture_edit(&edit)).await?;
                    GitRun {
                        git_sha: kept.revision.as_str().into(),
                        base_git_sha: kept.base.map(|base| base.as_str().into()),
                        dirty_worktree: kept.dirty,
                        ..GitRun::default()
                    }
                }
            };
            Ok::<_, Error>(git)
        };
        let git = self.kept.get_or_try_init(keep).await?;
        // Collection may have dropped it since the last time.
        if let Some(store) = self.shared.as_ref().filter(|_| !git.git_sha.is_empty()) {
            publish(self.root.clone(), &git.git_sha, store).await?;
            if self.compute {
                self.precompile(store).await?;
            }
        }
        Ok(git.clone())
    }
}

impl Keeper {
    /// Spare the workers the compiler. Only asks the store about what it still has. Otherwise this runs build scripts of the project, so only where its code may run.
    async fn precompile(&self, store: &ProjectStore) -> Result<()> {
        let graph = &self.compilation.graph;
        if rust::operations(graph).is_empty() {
            return Ok(());
        }
        let view = self.view.clone();
        let tree = blocking(move || Tree::create(view)).await?;
        rust::precompile(Arc::new(tree), graph, store).await
    }
}

/// The methods of every actor by its name in the source.
fn methods(view: &GitVfs, compiled: &Compilation) -> Result<Map<String, Map<String, Method>>> {
    let sources = tl_leaf::Sources::new(view)?;
    let actors = compiled.names.actors.iter();
    let described = actors.filter_map(|(name, id)| Some((name, &compiled.graph.actors.get(id)?.call)));
    let described = described.map(|(name, call)| {
        let found = tl_leaf::actor_methods(&sources, &call.file, &call.symbol)?;
        let methods = found.into_iter().map(|(name, ActorMethod { params, yields })| {
            let params = params.into_iter().filter(|param| !param.rest).map(|param| {
                let default = param.default.map(serde_json::from_value).transpose().map_err(runtime)?;
                Ok((param.name, param.ty, default))
            });
            Ok((name, Method { params: params.collect::<Result<_>>()?, yields }))
        });
        Ok((name.clone(), methods.collect::<Result<_>>()?))
    });
    described.collect()
}

/// What a version pins. Only `ProjectSources::pins` knows which projects these are.
fn dependencies(view: &GitVfs) -> Result<Vec<Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, false)?;
    let pin = |(alias, pin): (String, tl_lang::Pin)| Dependency {
        alias,
        git: pin.git,
        rev: pin.rev,
        sha: pin.sha,
        ..Dependency::default()
    };
    Ok(pins.deps.into_iter().map(pin).collect())
}

fn compile(
    root: &Path,
    read: Read,
    catalog: &Catalog,
    shared: Option<ProjectStore>,
    compute: bool,
) -> Result<Frozen> {
    let Read { view, preview, edited, git, edit } = read;
    let version = Version::compile(view)?;
    catalog.learn(&version);
    let Version { view, manifest, compilation } = version;
    let actors = methods(&view, &compilation)?;
    let held = Arc::new(Keeper {
        root: root.to_owned(),
        git,
        edit,
        shared,
        kept: OnceCell::new(),
        view: view.clone(),
        compilation: compilation.clone(),
        compute,
    });
    let presets = manifest.run.into_iter().map(|(name, preset)| {
        (name, Preset { targets: preset.targets, cache: preset.cache, branch: preset.branch })
    });
    let apps = manifest.app.into_iter().map(|(name, app)| SchemaApp {
        name,
        entry: app.entry,
        read: app.read,
        write: app.write,
        actors: app.actors,
        secrets: app.secrets,
        allowed_origins: app.allowed_origins,
    });
    let dependencies = dependencies(&view)?;
    let (presets, apps) = (presets.collect(), apps.collect());
    let file = Arc::new(move |path: &str| tl_source::Vfs::text(&*view, path));
    Ok(Frozen { compilation, preview, edited, held, presets, apps, actors, dependencies, file })
}

#[async_trait]
impl Sources for ProjectSources {
    async fn freeze(
        &self,
        branch: &str,
        source: &Source,
        overrides: &Map<String, Preview>,
    ) -> Result<Frozen> {
        let sha = match source {
            Source::Current => None,
            Source::Commit(sha) => Some(sha.as_str().to_owned()),
            Source::Recorded(id) => Some(self.recorded(&id.to_string()).await?),
            Source::Tree(_) => return Err(uncommitted()),
        };
        let (root, branch, replaced) = (self.root.clone(), branch.to_owned(), overrides.clone());
        let (catalog, compiled, shared) = (self.catalog.clone(), self.compiled.clone(), self.shared.clone());
        let compute = self.compute;
        blocking(move || {
            let repo = repository(&root)?;
            let sha = match sha {
                None if repo.bare() => Some(pushed(&root, &branch)?.as_str().to_owned()),
                sha => sha,
            };
            // Reading the fingerprint before the code makes a change in between show.
            let key = match &sha {
                // Whether a checkout may still replace a dependency is only found out by reading it.
                _ if !replaced.is_empty() => None,
                Some(sha) => Some(Key::Commit(sha.clone())),
                None => repo.fingerprint(&root)?.map(Key::Checkout),
            };
            let read = || {
                let read = match &sha {
                    Some(sha) => commit(&repo, sha, &replaced, None)?,
                    None => checkout(&repo, &replaced, None)?,
                };
                compile(&root, read, &catalog, shared, compute)
            };
            match key {
                Some(key) => compiled.get(key, read),
                None => read(),
            }
        })
        .await
    }

    async fn dependencies(&self, branch: &str, visible: &Set<String>) -> Result<Vec<Dependency>> {
        self.pins(self.current(branch).await?, visible).await
    }

    async fn against(
        &self,
        branch: &str,
        aliases: &[String],
        project: &str,
        new: &Preview,
    ) -> Result<Frozen> {
        self.replacing(self.current(branch).await?, aliases, project, new).await
    }
}
