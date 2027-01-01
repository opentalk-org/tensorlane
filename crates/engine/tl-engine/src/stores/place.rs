//! Where stores are, and how the first use of a place makes one.
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use tl_core::{Result, invalid, runtime};
use tl_objects::{LocalObjects, LocalObjectsConfig, Objects, S3Objects};
use tl_run::StoreId;

use super::bucket::Bucket;
use super::header::{HEADER, Header};
use super::project::StoreHost;

pub(super) const ORIGINS: &str = "origins";

/// Where the objects of a store are.
#[derive(Clone, Debug)]
pub enum Place {
    Disk(PathBuf),
    /// A prefix of a bucket. The directory only remembers which one, so that a change of settings cannot
    /// silently start an empty store.
    Bucket {
        bucket: Bucket,
        pointer: PathBuf,
    },
}

impl Place {
    /// The part of `bucket` for `project`, or `dir` without one.
    pub fn of(dir: &Path, bucket: Option<Bucket>, project: &str) -> Result<Self> {
        Ok(match bucket {
            None => Self::Disk(dir.to_owned()),
            Some(bucket) => Self::Bucket { bucket: bucket.at(project)?, pointer: dir.to_owned() },
        })
    }

    pub(super) fn dir(&self) -> &Path {
        match self {
            Self::Disk(dir) | Self::Bucket { pointer: dir, .. } => dir,
        }
    }

    /// Repositories with the sources of versions that this store fetched, one for each other store.
    pub fn origins(&self) -> PathBuf {
        self.dir().join(ORIGINS)
    }

    /// The URL of the bucket, if it is one.
    pub fn bucket(&self) -> Option<String> {
        match self {
            Self::Disk(_) => None,
            Self::Bucket { bucket, .. } => Some(bucket.location()),
        }
    }

    /// The store that the directory names, or `None` before the first use. Fails if it belongs to another place.
    pub fn known(&self) -> Result<Option<StoreId>> {
        Ok(self.header()?.map(|header| StoreId(header.store_id)))
    }

    /// The store that is there now. Unlike `ProjectStore::open` this never makes one.
    pub async fn stored(&self) -> Result<Option<StoreId>> {
        let Self::Bucket { bucket, .. } = self else { return self.known() };
        let Some((header, _)) = bucket.open()?.get(HEADER).await? else { return Ok(None) };
        Ok(Some(StoreId(Header::parse(&header)?.store_id)))
    }

    /// Forget what the directory remembers if the bucket has another store by now, or none. The next use then takes
    /// what is there.
    pub async fn follow(&self) -> Result<()> {
        let Some(known) = self.known()? else { return Ok(()) };
        if self.stored().await?.as_ref() == Some(&known) {
            return Ok(());
        }
        // The header goes last, so that this starts again after a crash.
        let gone = |done: std::io::Result<()>| match done {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                Err(runtime(format!("{error}: {}", self.dir().display())))
            }
            _ => Ok(()),
        };
        gone(fs::remove_dir_all(self.origins()))?;
        gone(fs::remove_file(self.dir().join(HEADER)))
    }

    /// What the directory says about its store, or `None` before the first use.
    pub(super) fn header(&self) -> Result<Option<Header>> {
        let Some(header) = Header::read(&self.dir().join(HEADER))? else { return Ok(None) };
        if header.bucket.as_deref().map(|bucket| bucket.trim_end_matches('/')) != self.bucket().as_deref() {
            let kept = header.bucket.as_deref().unwrap_or("its own directory");
            let asked = self.bucket().unwrap_or_else(|| "none".into());
            return Err(invalid(format!(
                "this store keeps its data in {kept}, but the settings name the bucket {asked}; changing them \
                 does not move data, so choose a fresh store"
            )));
        }
        Ok(Some(header))
    }

    pub(super) fn objects(&self, host: &StoreHost, id: &StoreId) -> Result<Arc<dyn Objects>> {
        Ok(match self {
            Self::Disk(root) => Arc::new(directory(root, host, id)?),
            Self::Bucket { bucket, .. } => Arc::new(bucket.open()?),
        })
    }

    pub(super) async fn create(&self) -> Result<Header> {
        fs::create_dir_all(self.dir())
            .map_err(|error| runtime(format!("{error}: {}", self.dir().display())))?;
        let mut header = Header::fresh();
        if let Self::Bucket { bucket, .. } = self {
            header = header_of(&bucket.open()?, header).await?;
            header.bucket = self.bucket();
        }
        header.create(&self.dir().join(HEADER))
    }
}

pub(super) fn directory(root: &Path, host: &StoreHost, id: &StoreId) -> Result<LocalObjects> {
    LocalObjects::open(LocalObjectsConfig { root: root.to_owned(), lock_dir: host.locks(id) })
}

/// The header of a bucket, which a store on another machine may have written before.
async fn header_of(objects: &S3Objects, fresh: Header) -> Result<Header> {
    let body = Bytes::from(fresh.text()?);
    if objects.put_if_absent(HEADER, body).await?.is_some() {
        return Ok(fresh);
    }
    let found = objects.get(HEADER).await?.ok_or_else(|| runtime("the bucket lost its store.toml"))?;
    Header::parse(&found.0)
}
