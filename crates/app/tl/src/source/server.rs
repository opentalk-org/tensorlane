//! The code of a project for `tl-server`: a checkout as it is now, or a bare repository that somebody pushes to.
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use tl_api::{SchemaApp, Source};
use tl_core::{Error, Hash, Map, Result, invalid, runtime};
use tl_engine::{Engine, LocalEngine, ProjectStore};
use tl_graph::Compilation;
use tl_leaf::ActorMethod;
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::{Caller, GitRevision, GitRun, Preview, StoreId};
use tl_server::{Dependency, Frozen, Held, Method, Preset, Sources};
use tokio::sync::OnceCell;

use super::shared::publish;
use super::{Catalog, Version, blocking, mount, overrides, repository};

pub struct ProjectSources {
    root: PathBuf,
    store: StoreId,
    engine: LocalEngine,
    catalog: Arc<Catalog>,
    /// Where peers read the code from, in a cluster.
    shared: Option<ProjectStore>,
    /// The checkout of the last request, which most requests ask for again.
    last: Arc<Mutex<Option<(Hash, Frozen)>>>,
}

impl ProjectSources {
    pub fn new(
        root: PathBuf,
        engine: LocalEngine,
        catalog: Arc<Catalog>,
        shared: Option<ProjectStore>,
    ) -> Self {
        let store = engine.config().store_id.clone();
        Self { root, store, engine, catalog, shared, last: Arc::default() }
    }

    /// The source of a version in the store.
    async fn recorded(&self, commit: &str) -> Result<String> {
        let caller = Caller::unlimited("source", self.store.clone());
        let entry = self.engine.log(&caller, commit, 1).await?.into_iter().next();
        let sha = entry.map(|entry| entry.git_sha).filter(|sha| !sha.is_empty());
        sha.ok_or_else(|| Error::NotFound(format!("version {commit} has no source of its own")))
    }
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

/// Code that was read, before anybody keeps it.
struct Read {
    view: GitVfs,
    preview: Preview,
    edited: bool,
    git: GitRun,
    /// Changes of a checkout that no commit has.
    edit: Option<Arc<GitVfs>>,
}

/// Read a checkout as it is.
fn checkout(repo: &GitRepository, replaced: &Map<String, Preview>) -> Result<Read> {
    let view = repo.working_tree(&Map::new())?;
    let (preview, mut replacing) = (view.preview(), overrides(repo, &view)?);
    replacing.extend(replaced.clone());
    let edited = matches!(preview, Preview::Tree(_)) || !replacing.is_empty();
    if !replacing.is_empty() {
        // No commit could name these dependencies, so the run has no source that anybody could compile again.
        let git = GitRun { dirty_worktree: true, deps_overridden: true, ..GitRun::default() };
        return Ok(Read { view: mount(repo, view, &replacing)?, preview, edited, git, edit: None });
    }
    let edit = repo.assign_edit(repo.root(), &preview)?;
    let view = mount(repo, repo.at_preview(&preview)?, &Map::new())?;
    Ok(Read { view, preview, edited, git: GitRun::default(), edit: Some(Arc::new(edit)) })
}

/// A commit as it was, perhaps with other dependencies.
fn commit(repo: &GitRepository, sha: &str, replaced: &Map<String, Preview>) -> Result<Read> {
    let source = repo.run_source("", sha)?;
    let view = mount(repo, repo.at_preview(&source)?, replaced)?;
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
        }
        Ok(git.clone())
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

fn dependencies(view: &GitVfs) -> Result<Vec<Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, false)?;
    let pin = |(alias, pin): (String, tl_lang::Pin)| Dependency {
        alias,
        git: pin.git,
        rev: pin.rev,
        sha: pin.sha,
        project: None,
    };
    Ok(pins.deps.into_iter().map(pin).collect())
}

fn compile(root: &Path, read: Read, catalog: &Catalog, shared: Option<ProjectStore>) -> Result<Frozen> {
    let Read { view, preview, edited, git, edit } = read;
    let version = Version::compile(view)?;
    catalog.learn(&version);
    let Version { view, manifest, compilation } = version;
    let actors = methods(&view, &compilation)?;
    let held = Arc::new(Keeper { root: root.to_owned(), git, edit, shared, kept: OnceCell::new() });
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
    Ok(Frozen { compilation, preview, edited, held, presets, apps, actors, dependencies })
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
            Source::Tree(_) => {
                return Err(invalid("this server takes no uncommitted code, push a commit instead"));
            }
        };
        let (root, branch, replaced) = (self.root.clone(), branch.to_owned(), overrides.clone());
        let (catalog, last, shared) = (self.catalog.clone(), self.last.clone(), self.shared.clone());
        blocking(move || {
            let repo = repository(&root)?;
            if let Some(sha) = &sha {
                return compile(&root, commit(&repo, sha, &replaced)?, &catalog, shared);
            }
            if repo.bare() {
                let read = commit(&repo, pushed(&root, &branch)?.as_str(), &replaced)?;
                return compile(&root, read, &catalog, shared);
            }
            // Equal fingerprints mean equal code. Reading it before the code makes a change in between show.
            let print = repo.fingerprint(&root)?.filter(|_| replaced.is_empty());
            let mut last = last.lock().unwrap_or_else(PoisonError::into_inner);
            if let (Some(print), Some((known, frozen))) = (&print, &*last)
                && print == known
            {
                return Ok(frozen.clone());
            }
            let frozen = compile(&root, checkout(&repo, &replaced)?, &catalog, shared)?;
            *last = print.map(|print| (print, frozen.clone()));
            Ok(frozen)
        })
        .await
    }
}
