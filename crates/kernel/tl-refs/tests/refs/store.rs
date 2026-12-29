//! The store under the refs, with a view of what they ask from it.
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::Result;
use tl_objects::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload};
use tl_types::CasToken;
use tokio::sync::Notify;

/// Real store that counts reads and listings, and can stop a writer at a chosen moment.
pub struct Probe {
    store: Arc<dyn Objects>,
    pub gets: AtomicUsize,
    pub lists: AtomicUsize,
    /// Creating this key reports to `arrived` and then waits for `gate`.
    pub held: Mutex<Option<String>>,
    pub arrived: Notify,
    pub gate: Notify,
    /// Created right after the next listing has read its page.
    pub late: Mutex<Option<(String, Bytes)>>,
}

impl Probe {
    pub fn new(store: Arc<dyn Objects>) -> Arc<Self> {
        Arc::new(Self {
            store,
            gets: AtomicUsize::default(),
            lists: AtomicUsize::default(),
            held: Mutex::default(),
            arrived: Notify::default(),
            gate: Notify::default(),
            late: Mutex::default(),
        })
    }
}

#[async_trait]
impl Objects for Probe {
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
        let held = self.held.lock().unwrap().take_if(|held| held == key);
        if held.is_some() {
            self.arrived.notify_one();
            self.gate.notified().await;
        }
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
        let page = self.store.list(prefix, after, limit).await?;
        let late = self.late.lock().unwrap().take();
        if let Some((key, data)) = late {
            self.store.put_if_absent(&key, data).await?;
        }
        Ok(page)
    }

    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}
