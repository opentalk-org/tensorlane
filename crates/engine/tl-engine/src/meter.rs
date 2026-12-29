//! The local store as the engine uses it: it counts payload requests, and keeps what a run only stages for
//! itself on this machine.
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::{Map, Result};
use tl_objects::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload, Tally};
use tl_tables::{is_metadata, pack_scope};
use tl_types::CasToken;

pub(crate) struct Metered {
    store: Arc<dyn Objects>,
    /// Holds the packs of staging scopes. Without one they are in the store too.
    scratch: Option<Arc<dyn Objects>>,
    /// Scopes of the runs in progress, with the packs that they staged so far.
    staged: Mutex<Map<String, Vec<String>>>,
}

impl Metered {
    pub fn new(store: Arc<dyn Objects>, scratch: Option<Arc<dyn Objects>>) -> Self {
        Self { store, scratch, staged: Mutex::default() }
    }

    fn staged(&self) -> MutexGuard<'_, Map<String, Vec<String>>> {
        self.staged.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn local(&self, key: &str) -> Option<&Arc<dyn Objects>> {
        let scratch = self.scratch.as_ref()?;
        pack_scope(key).filter(|scope| self.staged().contains_key(*scope)).map(|_| scratch)
    }

    /// Keep the packs of `scope` on this machine until `discard`.
    pub fn stage(&self, scope: &str) {
        self.staged().entry(scope.to_owned()).or_default();
    }

    /// Delete the packs that this process staged below a scope, and forget it.
    pub async fn discard(&self, scope: &str) -> Result<()> {
        let keys = self.staged().get(scope).cloned().unwrap_or_default();
        if !keys.is_empty() {
            self.delete_batch(&keys).await?;
        }
        self.staged().remove(scope);
        Ok(())
    }

    fn read(&self, key: &str) -> &Arc<dyn Objects> {
        self.local(key).unwrap_or_else(|| {
            if !is_metadata(key) {
                Tally::add_get();
            }
            &self.store
        })
    }

    fn write(&self, key: &str) -> &Arc<dyn Objects> {
        if let Some(scope) = pack_scope(key)
            && let Some(keys) = self.staged().get_mut(scope)
        {
            keys.push(key.to_owned());
        }
        self.local(key).unwrap_or_else(|| {
            if !is_metadata(key) {
                Tally::add_put();
            }
            &self.store
        })
    }
}

#[async_trait]
impl Objects for Metered {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.local(key).unwrap_or(&self.store).head(key).await
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.read(key).get(key).await
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.read(key).get_ranges(key, ranges, if_match).await
    }

    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.read(key).get_stream(key, range, if_match).await
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.write(key).put(key, data).await
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.write(key).put_if_absent(key, data).await
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.write(key).put_if_match(key, expected, data).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        let (local, stored): (Vec<_>, Vec<_>) = keys.iter().cloned().partition(|k| self.local(k).is_some());
        let mut gone = 0;
        if let Some(scratch) = self.scratch.as_ref().filter(|_| !local.is_empty()) {
            gone += scratch.delete_batch(&local).await?;
        }
        if !stored.is_empty() {
            gone += self.store.delete_batch(&stored).await?;
        }
        Ok(gone)
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        self.store.list(prefix, after, limit).await
    }

    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}
