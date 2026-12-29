//! Other stores by their place, for `fetch`, `pull` and `push`, and what a server hands out of its own.
use std::path::Path;
use std::sync::Arc;

use tl_core::{Error, Result, invalid};
use tl_objects::{HttpObjects, Objects};
use tl_refs::{ObjectRefs, RefKeys, Refs, RefsBackend};
use tl_run::StoreId;
use tl_tables::is_committed;

use super::bucket::Bucket;
use super::header::{HEADER, Header};
use super::project::{StoreHost, directory};
use crate::RemoteStore;
use crate::migrate::home;

/// Whether another store may read this object to fetch or pull a branch: branches, the data and sources behind them,
/// and where the refs are. Secrets, tokens and runs stay out.
pub fn is_upstream(key: &str) -> bool {
    is_committed(key)
        || key == RefKeys::migrated_to()
        || key.starts_with(RefKeys::heads())
        || key.starts_with(&RefKeys::git(""))
}

fn missing(place: &str) -> Error {
    Error::NotFound(format!("there is no store at {place}"))
}

impl RemoteStore {
    /// The store directory at `path`, or that of the project there.
    pub async fn on_disk(path: &Path, host: &StoreHost) -> Result<Self> {
        let place = path.display().to_string();
        for root in [&path.join(".tensorlane"), path] {
            if let Some(header) = Header::read(&root.join(HEADER))? {
                if let Some(bucket) = header.bucket {
                    return Err(invalid(format!("the data of {place} is in {bucket}, use that address")));
                }
                let objects = directory(root, host, &StoreId(header.store_id))?;
                return Self::over(&place, Arc::new(objects)).await;
            }
        }
        Err(missing(&place))
    }

    pub async fn in_bucket(bucket: &Bucket) -> Result<Self> {
        let (place, objects) = (bucket.location(), bucket.open()?);
        objects.head(HEADER).await?.ok_or_else(|| missing(&place))?;
        Self::over(&place, Arc::new(objects)).await
    }

    /// The store of a project that `tl server` serves at `https://host`. It is read-only.
    pub async fn on_server(server: &str, project: &str, token: &str, ca: Option<&[u8]>) -> Result<Self> {
        let objects = HttpObjects::new(server, project, token, ca)?;
        Self::over(&format!("{server}/{project}"), Arc::new(objects)).await
    }

    async fn over(place: &str, objects: Arc<dyn Objects>) -> Result<Self> {
        let refs = ObjectRefs::new(objects.clone());
        match home(refs.get(RefKeys::migrated_to()).await?.body.as_deref()) {
            Some(RefsBackend::Object) => Ok(Self { objects, refs: Arc::new(refs) }),
            Some(RefsBackend::Postgres) => {
                Err(invalid(format!("the refs of {place} are in PostgreSQL, which only its own hosts reach")))
            }
            None => Err(invalid(format!("the store at {place} is closed"))),
        }
    }
}
