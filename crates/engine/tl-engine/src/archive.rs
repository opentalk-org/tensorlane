//! Sources of runs in a bare Git repository.
use std::path::PathBuf;

use async_trait::async_trait;
use tl_core::{Map, Result, runtime};
use tl_graph::Compilation;
use tl_repo::{Dependency, GitRepository, GitVfs, RunHistory};
use tl_run::{GitRevision, GitRun, Preview};
use tl_source::Vfs;

use crate::engine::compile;
use crate::seams::{RunArchive, SourcePack};

/// The dependencies of one project as its lock pins them.
pub fn source_pins(view: &dyn Vfs) -> Result<Map<String, Dependency>> {
    let (_, pins) = tl_lang::project_pins(view, false)?;
    let pin = |(alias, pin): (String, tl_lang::Pin)| {
        let revision = GitRevision::parse(&pin.sha)?;
        Ok((alias, Dependency { git: pin.git, revision, path: pin.path }))
    };
    pins.deps.into_iter().map(pin).collect()
}

/// The source of an earlier run with its dependencies.
pub fn archived_source(repo: &GitRepository, sha: &str) -> Result<GitVfs> {
    let view = repo.at_preview(&repo.run_source("", sha)?)?;
    let direct = source_pins(&view)?;
    repo.mount_sources(view, &direct, &Map::new(), None, |_, view| source_pins(view))
}

/// The repository that holds the commits of runs, with everything that they depend on.
pub struct GitArchive {
    dir: PathBuf,
}

impl GitArchive {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }
}

#[async_trait]
impl RunArchive for GitArchive {
    async fn pack(&self, run: &GitRun) -> Result<Option<SourcePack>> {
        if run.git_sha.is_empty() {
            return Ok(None);
        }
        let (dir, run) = (self.dir.clone(), run.clone());
        let pack = tokio::task::spawn_blocking(move || {
            let repo = GitRepository::open(&dir)?;
            // A run that this repository captured has to be the same one. Others are only known by their commit.
            let captured = !run.run_id.is_empty() && repo.find_run(&run.run_id)?.is_some();
            let file = if captured {
                repo.archive_run(&run.run_id, &run.git_sha, None)?
            } else {
                repo.pack_source(&Preview::Commit(GitRevision::parse(&run.git_sha)?))?
            };
            let (pack, index) = tl_repo::read_indexed(file)?;
            Ok(Some(SourcePack { pack: pack.into(), index: index.into() }))
        });
        pack.await.map_err(runtime)?
    }

    async fn compile(&self, run: &GitRun) -> Result<Compilation> {
        let (dir, sha) = (self.dir.clone(), run.git_sha.clone());
        let compiled = tokio::task::spawn_blocking(move || {
            compile(&archived_source(&GitRepository::open(&dir)?, &sha)?)
        });
        compiled.await.map_err(runtime)?
    }

    async fn release(&self, run_id: &str) -> Result<()> {
        let (dir, id) = (self.dir.clone(), run_id.to_owned());
        let released = tokio::task::spawn_blocking(move || {
            let mut repo = GitRepository::open(&dir)?;
            // Another repository may have made the run.
            let Some(run) = repo.find_run(&id)? else { return Ok(()) };
            repo.release(&id, &run)
        });
        released.await.map_err(runtime)?
    }
}
