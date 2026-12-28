//! The storage kernel over a real directory, with every object request counted.
mod packs;
mod reads;
mod trees;
mod writes;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use tempfile::TempDir;
use tl_core::{Result, raw_hash};
use tl_objects::{
    ByteStream, LocalObjects, LocalObjectsConfig, ObjectEntry, ObjectMeta, ObjectRouter, Objects, Payload,
};
use tl_run::StoreId;
use tl_storage::{KernelStorage, PeerFetcher, SlabConfig, StorageConfig};
use tl_types::{CasToken, Extent};

/// Counts requests on their way to a store on disk.
struct Counted {
    store: LocalObjects,
    _dir: Arc<TempDir>,
    gets: AtomicUsize,
    /// Ranges asked for, before coalescing.
    ranges: AtomicUsize,
    puts: AtomicUsize,
}

impl Counted {
    fn open(dir: &Arc<TempDir>, name: &str) -> Arc<Self> {
        let config =
            LocalObjectsConfig { root: dir.path().join(name), lock_dir: dir.path().join("locks").join(name) };
        let store = LocalObjects::open(config).unwrap();
        Arc::new(Self {
            store,
            _dir: dir.clone(),
            gets: AtomicUsize::new(0),
            ranges: AtomicUsize::new(0),
            puts: AtomicUsize::new(0),
        })
    }

    /// `(GETs, ranges, PUTs)` since the last call.
    fn take(&self) -> (usize, usize, usize) {
        let take = |count: &AtomicUsize| count.swap(0, Ordering::SeqCst);
        (take(&self.gets), take(&self.ranges), take(&self.puts))
    }
}

#[async_trait]
impl Objects for Counted {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.store.head(key).await
    }
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.store.get(key).await
    }
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.ranges.fetch_add(ranges.len(), Ordering::SeqCst);
        self.store.get_ranges(key, ranges, if_match).await
    }
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.store.get_stream(key, range, if_match).await
    }
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.store.put(key, data).await
    }
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.store.put_if_absent(key, data).await
    }
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.puts.fetch_add(1, Ordering::SeqCst);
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

fn config(dir: &TempDir, slab_bytes: u64) -> StorageConfig {
    StorageConfig {
        slab: SlabConfig {
            dir: dir.path().join("slab"),
            store_id: StoreId("store".into()),
            max_bytes: slab_bytes,
            ring_files: 4,
            segment_bytes: 1 << 20,
        },
    }
}

struct Fixture {
    dir: Arc<TempDir>,
    objects: Arc<Counted>,
    storage: KernelStorage,
}

fn fixture(slab_bytes: u64, peers: Option<Arc<dyn PeerFetcher>>) -> Fixture {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let objects = Counted::open(&dir, "store");
    let router = ObjectRouter::new(objects.clone());
    let storage = KernelStorage::open(router, config(&dir, slab_bytes), peers).unwrap();
    Fixture { dir, objects, storage }
}

/// Reproducible bytes that no other seed has.
fn noise(seed: u64, len: usize) -> Bytes {
    let mut data = vec![0; len];
    blake3::Hasher::new().update(&seed.to_le_bytes()).finalize_xof().fill(&mut data);
    data.into()
}

async fn pack(storage: &dyn tl_storage::Storage, chunks: &[Bytes]) -> Vec<Extent> {
    let mut pack = storage.pack("scope");
    for chunk in chunks {
        pack.push(chunk.clone(), raw_hash(chunk)).unwrap();
    }
    pack.finish().await.unwrap().extents
}
