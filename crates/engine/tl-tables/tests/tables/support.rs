//! A table store over a real directory that counts requests and bytes, with a clock tests can move.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::TryStreamExt;
use tempfile::TempDir;
use tl_core::{Map, Result};
use tl_graph::{Field, LineageId, PersistMode, Schema, TypeSpec};
use tl_objects::{
    ByteStream, LocalObjects, LocalObjectsConfig, ObjectEntry, ObjectMeta, ObjectRouter, Objects, Payload,
    coalesce_ranges,
};
use tl_refs::ObjectRefs;
use tl_run::{CommitId, StoreId};
use tl_storage::{KernelStorage, SlabConfig, StorageConfig};
use tl_tables::{CommitOutcome, ScanRequest, TableStore, Tables, WriteRequest};
use tl_types::{CasToken, Commit, ReadSet, TableRoot, TargetKey};

/// Requests to one store since the last `take`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Requests {
    pub gets: u64,
    pub bytes: u64,
    pub puts: u64,
}

pub struct Counted {
    store: LocalObjects,
    gets: AtomicU64,
    bytes: AtomicU64,
    puts: AtomicU64,
    /// Added to the real clock.
    later_ms: AtomicU64,
    /// Added to that with every look at the clock.
    tick_ms: AtomicU64,
    /// `later_ms` when each object was written.
    written: Mutex<HashMap<String, u64>>,
    /// How many of the next `put_if_absent` find their name taken.
    taken: AtomicU64,
    /// Round trip of every request.
    latency_ms: AtomicU64,
}

impl Counted {
    pub fn open(dir: &TempDir, name: &str) -> Arc<Self> {
        let config =
            LocalObjectsConfig { root: dir.path().join(name), lock_dir: dir.path().join("locks").join(name) };
        let zero = AtomicU64::default;
        let store = LocalObjects::open(config).unwrap();
        Arc::new(Self {
            store,
            gets: zero(),
            bytes: zero(),
            puts: zero(),
            later_ms: zero(),
            tick_ms: zero(),
            written: Mutex::default(),
            taken: zero(),
            latency_ms: zero(),
        })
    }

    pub fn take(&self) -> Requests {
        let take = |count: &AtomicU64| count.swap(0, Ordering::SeqCst);
        Requests { gets: take(&self.gets), bytes: take(&self.bytes), puts: take(&self.puts) }
    }

    pub fn wait(&self, seconds: u64) {
        self.later_ms.fetch_add(seconds * 1000, Ordering::SeqCst);
    }

    /// Let `seconds` pass whenever somebody asks for the time.
    #[allow(dead_code, reason = "the parity benchmark has no use for it")]
    pub fn tick(&self, seconds: u64) {
        self.tick_ms.store(seconds * 1000, Ordering::SeqCst);
    }

    /// Pretend that the next `count` names for new objects are taken.
    #[allow(dead_code, reason = "the parity benchmark has no use for it")]
    pub fn take_names(&self, count: u64) {
        self.taken.store(count, Ordering::SeqCst);
    }

    #[allow(dead_code, reason = "used by the parity benchmark")]
    pub fn set_latency(&self, milliseconds: u64) {
        self.latency_ms.store(milliseconds, Ordering::SeqCst);
    }

    async fn travel(&self) {
        match self.latency_ms.load(Ordering::SeqCst) {
            0 => {}
            latency => tokio::time::sleep(std::time::Duration::from_millis(latency)).await,
        }
    }

    pub async fn keys(&self, prefix: &str) -> Vec<String> {
        self.store.list(prefix, None, 1000).await.unwrap().into_iter().map(|entry| entry.key).collect()
    }

    fn got(&self, bytes: usize) {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.bytes.fetch_add(bytes as u64, Ordering::SeqCst);
    }

    fn put_one(&self, key: &str) {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.written.lock().unwrap().insert(key.to_owned(), self.later_ms.load(Ordering::SeqCst));
    }
}

#[async_trait]
impl Objects for Counted {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.travel().await;
        self.store.head(key).await
    }
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.travel().await;
        let found = self.store.get(key).await?;
        self.got(found.as_ref().map_or(0, |(data, _)| data.len()));
        Ok(found)
    }
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.travel().await;
        let found = self.store.get_ranges(key, ranges, if_match).await?;
        // A store sends one request for each coalesced span, gaps included.
        for fetch in coalesce_ranges(ranges)?.fetches() {
            self.got((fetch.end - fetch.start) as usize);
        }
        Ok(found)
    }
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.travel().await;
        self.got(0);
        self.store.get_stream(key, range, if_match).await
    }
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.travel().await;
        self.put_one(key);
        self.store.put(key, data).await
    }
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.travel().await;
        self.put_one(key);
        let less = |count: u64| count.checked_sub(1);
        if self.taken.try_update(Ordering::SeqCst, Ordering::SeqCst, less).is_ok() {
            return Ok(None);
        }
        self.store.put_if_absent(key, data).await
    }
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.travel().await;
        self.put_one(key);
        self.store.put_if_match(key, expected, data).await
    }
    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        self.travel().await;
        self.store.delete_batch(keys).await
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        self.travel().await;
        let mut entries = self.store.list(prefix, after, limit).await?;
        let written = self.written.lock().unwrap();
        for entry in &mut entries {
            entry.modified_ms += written.get(&entry.key).copied().unwrap_or(0);
        }
        Ok(entries)
    }
    async fn server_time_ms(&self) -> Result<u64> {
        let later_ms = self.later_ms.fetch_add(self.tick_ms.load(Ordering::SeqCst), Ordering::SeqCst);
        Ok(self.store.server_time_ms().await? + later_ms)
    }
}

pub struct Fixture {
    pub dir: TempDir,
    pub objects: Arc<Counted>,
    pub store: TableStore,
}

/// Open tables over `router`, whose local store is `objects`.
pub fn tables(
    dir: &TempDir,
    router: &ObjectRouter,
    objects: Arc<dyn Objects>,
    slab_bytes: u64,
) -> TableStore {
    let slab = SlabConfig {
        dir: dir.path().join("slab"),
        store_id: StoreId("store".into()),
        max_bytes: slab_bytes,
        ring_files: 4,
        segment_bytes: 4 << 20,
    };
    let storage = KernelStorage::open(router.clone(), StorageConfig { slab }, None).unwrap();
    TableStore::new(storage, router.clone(), Arc::new(ObjectRefs::new(objects)))
}

pub fn fixture(slab_bytes: u64) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let objects = Counted::open(&dir, "store");
    let router = ObjectRouter::new(objects.clone());
    let store = tables(&dir, &router, objects.clone(), slab_bytes);
    Fixture { dir, objects, store }
}

pub fn schema(columns: &[(&str, TypeSpec)]) -> Schema {
    columns.iter().map(|(name, ty)| Field::new(*name, ty.clone())).collect()
}

/// `id` is the primary key.
pub fn keyed() -> Schema {
    let mut schema = schema(&[("id", TypeSpec::Int), ("text", TypeSpec::Str)]);
    schema[0].key = true;
    schema
}

pub fn ints(values: impl IntoIterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(values))
}

pub fn texts(values: impl IntoIterator<Item = impl AsRef<str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

pub fn descriptors(values: &[[u8; 52]]) -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter(values.iter()).unwrap())
}

pub fn batch(schema: &Schema, columns: Vec<ArrayRef>) -> RecordBatch {
    RecordBatch::try_from_iter_with_nullable(
        schema.iter().zip(columns).map(|(field, array)| (field.name.as_str(), array, true)),
    )
    .unwrap()
}

/// Rows of `keyed` where `text` names the key and a version.
pub fn rows(ids: impl IntoIterator<Item = i64>, version: &str) -> RecordBatch {
    let ids: Vec<_> = ids.into_iter().collect();
    let text = texts(ids.iter().map(|id| format!("{version}{id}")));
    batch(&keyed(), vec![ints(ids), text])
}

pub fn write(schema: &Schema, batches: Vec<RecordBatch>) -> WriteRequest {
    WriteRequest { scope: "main".into(), schema: schema.clone(), persist: PersistMode::Stored, batches }
}

pub fn request(table: &TableRoot, schema: &Schema) -> ScanRequest {
    ScanRequest {
        table: table.clone(),
        schema: schema.clone(),
        projection: None,
        row_range: None,
        filter_hint: None,
    }
}

pub async fn collect(store: &TableStore, req: ScanRequest) -> Vec<RecordBatch> {
    store.scan(req).await.unwrap().try_collect().await.unwrap()
}

/// All rows of a scan as one batch.
pub async fn read(store: &TableStore, req: ScanRequest) -> RecordBatch {
    let batches = collect(store, req).await;
    arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// `(id, text)` of a `keyed` table in stored order.
pub async fn pairs(store: &TableStore, table: &TableRoot) -> Vec<(i64, String)> {
    use arrow_array::cast::AsArray;
    let mut pairs = Vec::new();
    for batch in collect(store, request(table, &keyed())).await {
        let ids = batch.column(0).as_primitive::<arrow_array::types::Int64Type>().values().to_vec();
        let texts = batch.column(1).as_string::<i32>().iter().map(|text| text.unwrap().to_owned());
        pairs.extend(ids.into_iter().zip(texts.collect::<Vec<_>>()));
    }
    pairs
}

/// Reproducible bytes that no other seed has.
pub fn noise(seed: u64, len: usize) -> Bytes {
    let mut data = vec![0; len];
    blake3::Hasher::new().update(&seed.to_le_bytes()).finalize_xof().fill(&mut data);
    data.into()
}

pub fn target(name: &str) -> TargetKey {
    TargetKey { node: LineageId(name.into()), port: None }
}

pub fn commit(tables: impl IntoIterator<Item = (TargetKey, TableRoot)>, run: &str) -> Commit {
    let mut commit = Commit { tables: tables.into_iter().collect::<Map<_, _>>(), ..Commit::default() };
    commit.git.run_id = run.into();
    commit
}

/// Publish on top of the branch head, as a run that read it just now.
pub async fn publish(store: &TableStore, objects: &Counted, branch: &str, mut commit: Commit) -> CommitId {
    let (head, state) = store.resolve_head(branch).await.unwrap();
    commit.parent = head.clone();
    commit.created_ms = objects.server_time_ms().await.unwrap();
    let read_set = ReadSet { branch: branch.into(), expected_head: head, ..ReadSet::default() };
    match store.commit_cas(branch, state.token.as_ref(), &read_set, &commit).await.unwrap() {
        CommitOutcome::Published(id) => id,
        conflict => panic!("{conflict:?}"),
    }
}
