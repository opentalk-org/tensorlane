//! Which store belongs to a project of this machine, and what else it may read.
mod bucket;
pub mod removal;

use std::path::Path;

use async_trait::async_trait;
use tl_cli::LocalProject;
use tl_core::{Result, invalid};
use tl_engine::{InputPlace, Place, ProjectStore, RemoteOpener, RemoteStore, StoreHost};

pub use bucket::{BucketConfig, bucket_at};

use crate::paths::{cache, private_dir};

/// What this machine has for all stores.
pub fn host() -> Result<StoreHost> {
    let cache = cache()?;
    for dir in ["locks", "slab"] {
        private_dir(&cache.join(dir))?;
    }
    let postgres = std::env::var("TL_POSTGRES_URL").ok().filter(|url| !url.is_empty());
    Ok(StoreHost { cache, postgres })
}

/// The store of a checkout: its directory, or the bucket that the environment names.
pub fn local(dir: &Path, project: &str) -> Result<Place> {
    Place::of(dir, bucket::bucket_of_env()?, project)
}

pub async fn open(place: Place) -> Result<ProjectStore> {
    ProjectStore::open(place, &host()?).await
}

pub async fn of(project: &LocalProject) -> Result<ProjectStore> {
    open(local(&project.store, &project.name)?).await
}

/// Input files beside those of a project: the directory `TL_INPUT_ROOT`, and the buckets in `TL_INPUT_ORIGINS`.
pub fn inputs() -> Result<Vec<InputPlace>> {
    let mut found = Vec::new();
    if let Some(root) = std::env::var_os("TL_INPUT_ROOT") {
        let root = std::fs::canonicalize(&root)
            .map_err(|error| invalid(format!("TL_INPUT_ROOT: {error}: {}", root.display())))?;
        let prefix = url::Url::from_directory_path(&root).map_err(|()| invalid("invalid TL_INPUT_ROOT"))?;
        found.push(InputPlace::Disk { prefix: prefix.into(), root });
    }
    let origins = std::env::var("TL_INPUT_ORIGINS").unwrap_or_default();
    for origin in origins.split([',', ' ']).filter(|origin| !origin.is_empty()) {
        found.push(InputPlace::Bucket(bucket_at(origin)?));
    }
    Ok(found)
}

/// Other stores by their address, for `fetch`, `pull` and `push`.
pub struct Remotes;

#[async_trait]
impl RemoteOpener for Remotes {
    async fn open(&self, url: &str) -> Result<RemoteStore> {
        if url.starts_with("file://") {
            let path = url::Url::parse(url).ok().and_then(|url| url.to_file_path().ok());
            let path = path.ok_or_else(|| invalid(format!("invalid address {url}")))?;
            return RemoteStore::on_disk(&path, &host()?).await;
        }
        if url.starts_with("http://") || url.starts_with("https://") {
            return Err(invalid(format!(
                "{url} is a server, which does not hand out its store; use the address of its bucket"
            )));
        }
        RemoteStore::in_bucket(&bucket_at(url)?).await
    }
}
