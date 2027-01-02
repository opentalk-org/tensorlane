//! Where stores are, and how the first use of a place makes one.
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use tl_core::{Error, Result, invalid, runtime};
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

    /// The store that `dir` itself has. One that only points to a bucket has none. Fails for a link, which may lead
    /// anywhere.
    pub fn in_dir(dir: &Path) -> Result<Option<StoreId>> {
        let header = dir.join(HEADER);
        for path in [dir, &header] {
            match fs::symlink_metadata(path) {
                Ok(found) if found.is_symlink() => {
                    return Err(invalid(format!("a store is no symbolic link: {}", path.display())));
                }
                Ok(found) if path == dir && !found.is_dir() => return Ok(None),
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(runtime(format!("{error}: {}", path.display()))),
            }
        }
        let header = Header::read(&header)?.filter(|header| header.bucket.is_none());
        Ok(header.map(|header| StoreId(header.store_id)))
    }

    /// The store directory at `path`, or that of the project there. Fails if neither has the data of a store.
    pub fn on_disk(path: &Path) -> Result<Self> {
        for root in [path.join(".tensorlane"), path.to_owned()] {
            if let Some(header) = Header::read(&root.join(HEADER))? {
                header.here(&path.display().to_string())?;
                return Ok(Self::Disk(root));
            }
        }
        Err(missing(&path.display().to_string()))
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

    /// The objects of the store that is there now, and which one it is. This never makes one.
    pub(super) async fn existing(&self, host: &StoreHost) -> Result<(Arc<dyn Objects>, StoreId)> {
        let place = self.bucket().unwrap_or_else(|| self.dir().display().to_string());
        let (objects, known): (Arc<dyn Objects>, _) = match self {
            Self::Disk(root) => {
                let id = self.known()?.ok_or_else(|| missing(&place))?;
                (Arc::new(LocalObjects::existing(config(root, host, &id))?), Some(id))
            }
            Self::Bucket { bucket, .. } => (Arc::new(bucket.open()?), None),
        };
        // What was opened counts, as somebody may have put another store there meanwhile.
        let id = identity(&*objects, &place).await?;
        match known.is_some_and(|known| known != id) {
            true => Err(invalid(format!("another store replaced the one at {place}"))),
            false => Ok((objects, id)),
        }
    }

    /// The store that is there now. Unlike `ProjectStore::open` this never makes one.
    pub async fn stored(&self) -> Result<Option<StoreId>> {
        let Self::Bucket { bucket, .. } = self else { return self.known() };
        let Some((header, _)) = bucket.open()?.get(HEADER).await? else { return Ok(None) };
        Ok(Some(StoreId(Header::parse(&header)?.store_id)))
    }

    /// Forget what the directory remembers if it points to another bucket, or if the bucket has another store by now, or
    /// none. The next use then takes what is there. A store in the directory itself stays.
    pub async fn follow(&self) -> Result<()> {
        let Some(known) = Header::read(&self.dir().join(HEADER))? else { return Ok(()) };
        let Some(bucket) = known.bucket else { return Ok(()) };
        let same = self.bucket().as_deref() == Some(bucket.trim_end_matches('/'));
        if same && self.stored().await? == Some(StoreId(known.store_id)) {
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
            Self::Disk(root) => Arc::new(LocalObjects::open(config(root, host, id))?),
            Self::Bucket { bucket, .. } => Arc::new(bucket.open()?),
        })
    }

    /// Make a new store here. `false` if there is one already, which stays as it is.
    pub async fn claim(&self) -> Result<bool> {
        let fresh = Header::fresh();
        let id = fresh.store_id.clone();
        Ok(self.create(fresh).await?.store_id == id)
    }

    pub(super) async fn create(&self, mut header: Header) -> Result<Header> {
        fs::create_dir_all(self.dir())
            .map_err(|error| runtime(format!("{error}: {}", self.dir().display())))?;
        if let Self::Bucket { bucket, .. } = self {
            header = header_of(&bucket.open()?, header).await?;
            header.bucket = self.bucket();
        }
        header.create(&self.dir().join(HEADER))
    }
}

pub(super) fn missing(place: &str) -> Error {
    Error::NotFound(format!("there is no store at {place}"))
}

/// Which store these objects are. A header that points elsewhere has no data beside it.
pub(super) async fn identity(objects: &dyn Objects, place: &str) -> Result<StoreId> {
    let (header, _) = objects.get(HEADER).await?.ok_or_else(|| missing(place))?;
    Header::parse(&header)?.here(place)
}

fn config(root: &Path, host: &StoreHost, id: &StoreId) -> LocalObjectsConfig {
    LocalObjectsConfig { root: root.to_owned(), lock_dir: host.locks(id) }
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
