//! Refs that count requests and can fail or stall. The unit tests of `mesh::members` include this file too.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Result, runtime};
use tl_refs::{RefListEntry, RefState, Refs};
use tl_types::CasToken;

pub struct WatchedRefs {
    inner: Arc<dyn Refs>,
    lists: AtomicUsize,
    swaps: AtomicUsize,
    pub failing: AtomicBool,
    pub stalled: AtomicBool,
}

impl WatchedRefs {
    pub fn new(inner: Arc<dyn Refs>) -> Arc<Self> {
        let (lists, swaps, failing, stalled) = Default::default();
        Arc::new(Self { inner, lists, swaps, failing, stalled })
    }

    /// Listings and writes so far.
    pub fn requests(&self) -> (usize, usize) {
        (self.lists.load(SeqCst), self.swaps.load(SeqCst))
    }

    async fn answer(&self) -> Result<()> {
        while self.stalled.load(SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if self.failing.load(SeqCst) { Err(runtime("the store is gone")) } else { Ok(()) }
    }
}

#[async_trait]
impl Refs for WatchedRefs {
    async fn get(&self, key: &str) -> Result<RefState> {
        self.answer().await?;
        self.inner.get(key).await
    }

    async fn swap(&self, key: &str, old: Option<&CasToken>, new: Option<Bytes>) -> Result<Option<CasToken>> {
        self.swaps.fetch_add(1, SeqCst);
        self.answer().await?;
        self.inner.swap(key, old, new).await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<RefListEntry>> {
        self.lists.fetch_add(1, SeqCst);
        self.answer().await?;
        self.inner.list(prefix, after, limit).await
    }

    async fn batch_get(&self, keys: &[&str]) -> Result<Vec<Option<Bytes>>> {
        self.inner.batch_get(keys).await
    }

    async fn batch_put(&self, entries: &[(&str, Bytes)]) -> Result<()> {
        self.inner.batch_put(entries).await
    }
}
