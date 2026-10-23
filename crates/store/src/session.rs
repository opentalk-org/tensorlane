//! The Lance session every dataset of a store opens and writes with. Building an object
//! store is costly next to an open (an S3 client loads the CA bundle, reads the cgroup CPU
//! quota and resolves the endpoint), and Lance's registry keeps a store only while some
//! dataset uses it. All opens of a store share one registry, and the store holds the last
//! object store it was given, so one client serves the process.

use std::sync::{Arc, Mutex};

use lance::Dataset;
use lance::dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE};
use lance::io::{ObjectStore, ObjectStoreRegistry};
use lance::session::Session;

#[derive(Default)]
pub struct LanceSession {
    registry: Arc<ObjectStoreRegistry>,
    held: Mutex<Option<Arc<ObjectStore>>>,
}

impl LanceSession {
    /// A session for one open or write: caches of its own, as each dataset had, and the
    /// shared registry.
    pub fn session(&self) -> Arc<Session> {
        Arc::new(Session::new(
            DEFAULT_INDEX_CACHE_SIZE,
            DEFAULT_METADATA_CACHE_SIZE,
            self.registry.clone(),
        ))
    }

    /// Keep the object store `ds` uses alive for the next opens.
    pub async fn hold(&self, ds: &Dataset) {
        if let Ok(store) = ds.object_store(None).await {
            let mut held = self.held.lock().unwrap();
            if !held.as_ref().is_some_and(|h| Arc::ptr_eq(h, &store)) {
                *held = Some(store);
            }
        }
    }

    /// Object stores built so far (the test of this module counts them).
    pub fn stores_built(&self) -> u64 {
        self.registry.stats().misses
    }
}
