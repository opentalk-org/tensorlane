//! Other stores by their place, for `fetch`, `pull` and `push`.
use std::path::Path;
use std::sync::Arc;

use tl_core::{Error, Result, invalid};
use tl_objects::Objects;
use tl_refs::{ObjectRefs, RefKeys, Refs, RefsBackend};
use tl_run::StoreId;

use super::bucket::Bucket;
use super::header::{HEADER, Header};
use super::project::{StoreHost, directory};
use crate::RemoteStore;
use crate::migrate::home;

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
