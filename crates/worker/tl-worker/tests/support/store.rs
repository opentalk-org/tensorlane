//! A real store in a directory, which counts what is written and can hold uploads back.
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::TempDir;
use tl_core::Result;
use tl_objects::{
    ByteStream, LocalObjects, LocalObjectsConfig, ObjectEntry, ObjectMeta, ObjectRouter, Objects, Payload,
};
use tl_refs::ObjectRefs;
use tl_run::StoreId;
use tl_storage::{KernelStorage, SlabConfig, StorageConfig};
use tl_tables::TableStore;
use tl_types::CasToken;
use tokio::sync::Semaphore;

/// More uploads than any test makes.
const OPEN: usize = 1 << 20;

pub struct Counted {
    store: LocalObjects,
    /// Packs that were written.
    packs: AtomicU64,
    /// Every pack takes one permit for good.
    gate: Semaphore,
}

#[allow(dead_code, reason = "each test binary uses a part")]
impl Counted {
    pub fn packs(&self) -> u64 {
        self.packs.load(Ordering::SeqCst)
    }

    /// Let nothing through until `open`.
    pub fn close(&self) {
        self.gate.forget_permits(OPEN);
    }

    pub fn open(&self) {
        self.gate.add_permits(OPEN);
    }

    async fn written(&self, key: &str) -> Result<()> {
        if key.split('/').next() == Some("packs") {
            self.gate.acquire().await.map_err(tl_core::runtime)?.forget();
            self.packs.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[async_trait]
impl Objects for Counted {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.store.head(key).await
    }
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.store.get(key).await
    }
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        tag: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.store.get_ranges(key, ranges, tag).await
    }
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        tag: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.store.get_stream(key, range, tag).await
    }
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.written(key).await?;
        self.store.put(key, data).await
    }
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.written(key).await?;
        self.store.put_if_absent(key, data).await
    }
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.store.put_if_match(key, expected, data).await
    }
    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        self.store.delete_batch(keys).await
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        self.store.list(prefix, after, limit).await
    }
    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}

#[allow(dead_code, reason = "each test binary uses a part")]
pub struct Store {
    pub dir: TempDir,
    pub objects: Arc<Counted>,
    pub storage: KernelStorage,
    pub tables: TableStore,
}

pub fn store() -> Store {
    let dir = tempfile::tempdir().unwrap();
    let config = LocalObjectsConfig { root: dir.path().join("store"), lock_dir: dir.path().join("locks") };
    let store = LocalObjects::open(config).unwrap();
    let objects = Arc::new(Counted { store, packs: AtomicU64::new(0), gate: Semaphore::new(OPEN) });
    let router = ObjectRouter::new(objects.clone());
    let slab = SlabConfig {
        dir: dir.path().join("slab"),
        store_id: StoreId("store".into()),
        max_bytes: 0,
        ring_files: 4,
        segment_bytes: 4 << 20,
    };
    let storage = KernelStorage::open(router.clone(), StorageConfig { slab }, None).unwrap();
    let tables = TableStore::new(storage.clone(), router, Arc::new(ObjectRefs::new(objects.clone())));
    std::fs::create_dir(dir.path().join("scratch")).unwrap();
    Store { dir, objects, storage, tables }
}
