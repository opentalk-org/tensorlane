//! Code that the peers of a cluster read from the store, since they have no repository of the project.
use std::io::{Seek, Write};
use std::path::PathBuf;
use std::sync::Arc;

use tl_core::{Result, runtime};
use tl_engine::{ProjectStore, SourcePack};
use tl_repo::GitRepository;
use tl_run::{GitRevision, Preview};

use super::{Tree, blocking, repository};
use crate::paths::{cache, private_dir};

/// Sources of others that stay in the repository of this machine.
const KEPT: usize = 64;

/// Put the commit `sha` of the repository at `root` into the store, unless it is there.
pub async fn publish(root: PathBuf, sha: &str, store: &ProjectStore) -> Result<()> {
    let source = Preview::Commit(GitRevision::parse(sha)?);
    let pack = || {
        blocking(move || {
            let (pack, index) = tl_repo::read_indexed(repository(&root)?.pack_source(&source)?)?;
            Ok(SourcePack { pack: pack.into(), index: index.into() })
        })
    };
    store.put_source(sha, pack).await
}

/// The commit `sha` from the store, or `None` if nobody put it there.
pub async fn fetch(store: &ProjectStore, sha: &str) -> Result<Option<Arc<Tree>>> {
    let source = Preview::Commit(GitRevision::parse(sha)?);
    let dir = cache()?.join("sources.git");
    let here = {
        let dir = dir.clone();
        move || {
            private_dir(&dir)?;
            GitRepository::init_sources(&dir)?;
            let repo = GitRepository::open(&dir)?;
            match repo.stage_source(&source, None)? {
                None => Ok(Some(Arc::new(Tree::create(Arc::new(repo.pinned_source(&source)?))?))),
                Some(_) => Ok(None),
            }
        }
    };
    if let Some(tree) = blocking(here).await? {
        return Ok(Some(tree));
    }
    let Some(pack) = store.source_pack(sha).await? else { return Ok(None) };
    let sha = sha.to_owned();
    let tree = blocking(move || {
        let mut file = tempfile::tempfile().map_err(runtime)?;
        file.write_all(&pack).and_then(|()| file.rewind()).map_err(runtime)?;
        let tree = Tree::create(Arc::new(GitRepository::unpack_assignment(&dir, &sha, file)?))?;
        // The files are laid out, so the repository only saves the next download.
        GitRepository::open(&dir)?.prune_staged(KEPT)?;
        Ok(tree)
    });
    Ok(Some(Arc::new(tree.await?)))
}
