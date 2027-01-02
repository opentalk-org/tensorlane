//! Code of a project: frozen from Git, compiled, and laid out for the processes that run it.
mod catalog;
mod compiled;
mod read;
mod server;
mod shared;
mod tree;
mod upstreams;

use std::path::Path;
use std::sync::Arc;

use tl_core::{Error, Map, Result, invalid, runtime};
use tl_engine::{archived_source, source_pins};
use tl_graph::Compilation;
use tl_lang::{Frontend, Manifest};
use tl_repo::{GitRepository, GitVfs, Repository};
use tl_run::Preview;
use tl_source::Vfs;

pub use catalog::Catalog;
pub use compiled::Compiled;
pub use server::{ProjectSources, STAGED, uncommitted};
pub use tree::Tree;
pub use upstreams::{Siblings, on_disk};

/// One version of the code with its dependencies mounted.
pub struct Version {
    pub view: Arc<GitVfs>,
    pub manifest: Manifest,
    pub compilation: Arc<Compilation>,
}

/// `archive` has the code of `overrides`, unless that is in checkouts.
fn mount(
    repo: &GitRepository,
    view: GitVfs,
    overrides: &Map<String, Preview>,
    archive: Option<&Path>,
) -> Result<GitVfs> {
    let direct = source_pins(&view)?;
    repo.mount_sources(view, &direct, overrides, archive, |_, view| source_pins(view))
}

impl Version {
    fn compile(view: GitVfs) -> Result<Self> {
        let manifest = tl_lang::project_manifest(&view, None)?;
        let compilation = Arc::new(Frontend::new(tl_sql::validate_view).compile(&view)?);
        Ok(Self { view: Arc::new(view), manifest, compilation })
    }

    /// The checkout as it is now, with its uncommitted changes and the checkouts that replace dependencies.
    pub fn checkout(repo: &GitRepository) -> Result<Self> {
        let view = repo.working_tree(&Map::new())?;
        let overrides = overrides(repo, &view)?;
        Self::compile(mount(repo, view, &overrides, None)?)
    }

    pub fn archived(repo: &GitRepository, sha: &str) -> Result<Self> {
        Self::compile(archived_source(repo, sha)?)
    }
}

/// Checkouts that `tl.local.toml` puts in place of dependencies.
fn overrides(repo: &GitRepository, view: &GitVfs) -> Result<Map<String, Preview>> {
    let local = match repo.local_config()? {
        Some(text) => toml::from_str::<toml::Table>(&text)
            .map_err(|error| invalid(format!("tl.local.toml: {}", error.message())))?,
        None => return Ok(Map::new()),
    };
    if local.get("deps").and_then(|deps| deps.get("override")).is_none() {
        return Ok(Map::new());
    }
    let declared = |view: &dyn Vfs| Ok(tl_lang::project_manifest(view, None)?.deps.into_keys().collect());
    let (source, overrides) = repo.proposal(repo.root(), false, declared)?;
    // The checkout changed in between.
    if source != view.preview() { Err(Error::PlanStale) } else { Ok(overrides) }
}

pub fn repository(root: &Path) -> Result<GitRepository> {
    GitRepository::open(root).map_err(|_| invalid(format!("this is no Git repository: {}", root.display())))
}

/// Git and the compiler block, so they never run on a thread that drives other work.
pub async fn blocking<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(runtime)?
}
