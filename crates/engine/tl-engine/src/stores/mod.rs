//! The storage stack of one project store, assembled in the only order that works.
mod bucket;
mod documents;
mod header;
mod inputs;
mod objects;
mod place;
mod project;
mod remote;
mod removal;

use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

use tl_core::{Result, invalid};
use tl_objects::{InputFiles, LocalObjects, LocalObjectsConfig, ObjectRouter, Objects};
use tl_refs::Refs;
use tl_storage::{KernelStorage, PeerFetcher, StorageConfig};
use tl_tables::TableStore;
use tl_types::OriginId;

use crate::meter::Metered;

pub use bucket::{Bucket, BucketKeys, BucketService};
pub use documents::Document;
pub use inputs::{InputPlace, input_files};
pub use objects::ObjectStream;
pub use place::Place;
pub use project::{ProjectStore, StoreHost, StoreUse};
pub use remote::is_upstream;
pub use removal::Census;

/// What `EngineStores::open` needs.
pub struct StoresConfig {
    pub objects: Arc<dyn Objects>,
    pub refs: Arc<dyn Refs>,
    pub storage: StorageConfig,
    /// The mesh, in a cluster. Its workers read rows of other peers, so they must all be in the store.
    pub peers: Option<Arc<dyn PeerFetcher>>,
    /// Files outside the store that pipelines may read.
    pub inputs: InputFiles,
    /// Directory for rows that no commit lists.
    pub scratch: PathBuf,
}

/// Objects, refs, storage kernel and tables of one store, all behind one meter.
#[derive(Clone)]
pub struct EngineStores {
    refs: Arc<dyn Refs>,
    storage: KernelStorage,
    meter: Arc<Metered>,
    shared: Arc<RwLock<Shared>>,
}

struct Shared {
    router: ObjectRouter,
    tables: TableStore,
}

impl EngineStores {
    pub fn open(config: StoresConfig) -> Result<Self> {
        let StoresConfig { objects, refs, storage, peers, inputs, scratch } = config;
        let local = match peers {
            Some(_) => None,
            None => {
                let (root, lock_dir) = (scratch.join("rows"), scratch.join("locks"));
                let store = LocalObjects::open(LocalObjectsConfig { root, lock_dir })?;
                Some(Arc::new(store) as Arc<dyn Objects>)
            }
        };
        let meter = Arc::new(Metered::new(objects, local));
        let router = ObjectRouter::new(meter.clone());
        let storage = KernelStorage::open(router.clone(), storage, peers)?;
        let tables = TableStore::new(storage.clone(), router.clone(), refs.clone()).with_inputs(inputs);
        Ok(Self { refs, storage, meter, shared: Arc::new(RwLock::new(Shared { router, tables })) })
    }

    pub fn refs(&self) -> &Arc<dyn Refs> {
        &self.refs
    }

    pub fn storage(&self) -> &KernelStorage {
        &self.storage
    }

    /// Tables over all stores that are registered at this moment.
    pub fn tables(&self) -> TableStore {
        self.shared.read().unwrap_or_else(PoisonError::into_inner).tables.clone()
    }

    pub fn objects(&self) -> Arc<dyn Objects> {
        self.meter.clone()
    }

    /// Make the tables of an upstream store readable.
    pub fn register(&self, origin: OriginId, store: Arc<dyn Objects>) -> Result<()> {
        if origin == 0 {
            return Err(invalid("origin 0 is the local store"));
        }
        self.storage.register_origin(origin, store.clone())?;
        let mut shared = self.shared.write().unwrap_or_else(PoisonError::into_inner);
        shared.router.register(origin, store);
        let inputs = shared.tables.inputs().clone();
        let tables = TableStore::new(self.storage.clone(), shared.router.clone(), self.refs.clone());
        shared.tables = tables.with_inputs(inputs);
        Ok(())
    }

    pub fn knows(&self, origin: OriginId) -> bool {
        self.shared.read().unwrap_or_else(PoisonError::into_inner).router.get(origin).is_ok()
    }

    /// Keep what is written below `scope` out of the store, as far as nobody else has to read it.
    pub(crate) fn stage(&self, scope: &str) {
        self.meter.stage(scope);
    }

    /// Delete rows that no run needs any more.
    pub(crate) async fn discard(&self, scope: &str) -> Result<()> {
        self.meter.discard(scope).await
    }
}
