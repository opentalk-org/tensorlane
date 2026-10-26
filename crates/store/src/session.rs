//! The Lance session every dataset of a store opens and writes with. Building an object
//! store is costly next to an open (an S3 client loads the CA bundle, reads the cgroup CPU
//! quota and resolves the endpoint), and Lance's registry keeps a store only while some
//! dataset uses it. All opens of a store share one registry, and the store holds the last
//! object store it was given, so one client serves the process. They share one session too:
//! its caches of manifests, file footers, deletion vectors and index pages (all immutable
//! files) save a store round trip per cached object on every later read, within fixed
//! bounds.

use std::sync::{Arc, Mutex};

use lance::Dataset;
use lance::io::{ObjectStore, ObjectStoreRegistry};
use lance::session::Session;

/// Bytes of index pages the session caches.
const INDEX_CACHE: usize = 64 << 20;
/// Bytes of manifests, file metadata and deletion vectors the session caches. It keeps
/// the manifest of every version it saw, each as large as the table's fragment list: at
/// 256 MB a job yielding 5M rows into one table held 1.5 GB (`benches/README.md`).
const METADATA_CACHE: usize = 64 << 20;

pub struct LanceSession {
    registry: Arc<ObjectStoreRegistry>,
    held: Mutex<Option<Arc<ObjectStore>>>,
    session: Arc<Session>,
}

impl Default for LanceSession {
    fn default() -> Self {
        let registry = Arc::new(ObjectStoreRegistry::default());
        LanceSession {
            session: Arc::new(Session::new(INDEX_CACHE, METADATA_CACHE, registry.clone())),
            registry,
            held: Mutex::default(),
        }
    }
}

impl LanceSession {
    /// The session every open and write of the store shares.
    pub fn session(&self) -> Arc<Session> {
        self.session.clone()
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
