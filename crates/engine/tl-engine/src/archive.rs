//! Sources of runs in a bare Git repository.
use std::fs::{self, File};
use std::io::Seek;
use std::path::PathBuf;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Map, Result, runtime};
use tl_graph::Compilation;
use tl_repo::{GitRepository, Repository, RunHistory};
use tl_run::{GitRevision, GitRun};

use crate::engine::compile;
use crate::seams::{RunArchive, SourcePack};

/// The repository that holds the captured commit of each run. Sources with Git dependencies need an archive
/// that resolves them.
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
            let mut file = GitRepository::open(&dir)?.archive_run(&run.run_id, &run.git_sha, None)?;
            let temp = tempfile::tempdir().map_err(runtime)?;
            let (pack, index) = (temp.path().join("run.pack"), temp.path().join("run.idx"));
            let copy = File::create(&pack).and_then(|mut copy| {
                file.rewind()?;
                std::io::copy(&mut file, &mut copy)
            });
            copy.map_err(runtime)?;
            tl_repo::index_pack(&pack, &index)?;
            let read = |path| fs::read(path).map(Bytes::from).map_err(runtime);
            Ok(Some(SourcePack { pack: read(pack)?, index: read(index)? }))
        });
        pack.await.map_err(runtime)?
    }

    async fn compile(&self, run: &GitRun) -> Result<Compilation> {
        let (dir, sha) = (self.dir.clone(), GitRevision::parse(&run.git_sha)?);
        let compiled = tokio::task::spawn_blocking(move || {
            compile(&GitRepository::open(&dir)?.at_commit(&sha, &Map::new())?)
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
