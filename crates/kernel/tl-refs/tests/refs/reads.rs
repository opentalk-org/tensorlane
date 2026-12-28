//! How many objects a listing of refs reads.
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::Result;
use tl_objects::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload};
use tl_refs::{ObjectRefs, Refs};
use tl_types::CasToken;

use super::{body, keys, objects};

/// Real store that counts reads and listings.
struct Counted {
    store: Arc<dyn Objects>,
    gets: AtomicUsize,
    lists: AtomicUsize,
}

#[async_trait]
impl Objects for Counted {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.store.head(key).await
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.store.get(key).await
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        pin: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.store.get_ranges(key, ranges, pin).await
    }

    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        pin: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.store.get_stream(key, range, pin).await
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.store.put(key, data).await
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.store.put_if_absent(key, data).await
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.store.put_if_match(key, expected, data).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        self.store.delete_batch(keys).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        self.lists.fetch_add(1, Ordering::Relaxed);
        self.store.list(prefix, after, limit).await
    }

    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}

#[tokio::test]
async fn a_listing_reads_only_the_refs_it_returns_and_the_tombstones_between_them() {
    let dir = tempfile::tempdir().unwrap();
    let counted =
        Arc::new(Counted { store: objects(&dir), gets: AtomicUsize::new(0), lists: AtomicUsize::new(0) });
    let refs = ObjectRefs::new(counted.clone());
    for i in 0..80 {
        // Three live refs, two tombstones and live refs again.
        let value = if (3..5).contains(&i) { None } else { body("x") };
        assert!(refs.cas(&format!("refs/tags/{i:02}"), None, value).await.unwrap());
    }
    for (limit, gets, lists) in
        [(0, 0, 0), (1, 1, 1), (3, 3, 1), (4, 6, 1), (40, 42, 2), (78, 80, 2), (100, 80, 1)]
    {
        counted.gets.store(0, Ordering::Relaxed);
        counted.lists.store(0, Ordering::Relaxed);
        assert_eq!(keys(&refs, "refs/tags/", None, limit).await.len(), limit.min(78));
        let seen = (counted.gets.load(Ordering::Relaxed), counted.lists.load(Ordering::Relaxed));
        assert_eq!(seen, (gets, lists), "limit {limit}");
    }
}
