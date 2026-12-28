use std::path::Path;
use tl_core::Result;
use tl_repo::GitRepository;
use tl_store::Store;

pub fn recover_backup<S>(store: &Store<S>, repository: &Path) -> Result<()> {
    store.admin().recover_backup(|watermark| {
        if repository.try_exists().map_err(tl_core::runtime)? {
            GitRepository::open(repository)?.expire_backup(watermark)?;
        }
        Ok(())
    })
}
pub fn expire_backup<S>(store: &Store<S>, repository: &Path, watermark: &str, proof: &str) -> Result<()> {
    store
        .admin()
        .expire_backup(watermark, proof, || GitRepository::open(repository)?.expire_backup(watermark))
}
