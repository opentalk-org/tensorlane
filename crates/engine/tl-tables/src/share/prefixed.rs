//! A key prefix of a store, used as a store of its own.
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::Result;
use tl_objects::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload};
use tl_types::CasToken;

pub(crate) struct Prefixed {
    pub store: Arc<dyn Objects>,
    /// Ends with a slash.
    pub prefix: String,
}

impl Prefixed {
    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

#[async_trait]
impl Objects for Prefixed {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        self.store.head(&self.key(key)).await
    }
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        self.store.get(&self.key(key)).await
    }
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        self.store.get_ranges(&self.key(key), ranges, if_match).await
    }
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        self.store.get_stream(&self.key(key), range, if_match).await
    }
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        self.store.put(&self.key(key), data).await
    }
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.store.put_if_absent(&self.key(key), data).await
    }
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.store.put_if_match(&self.key(key), expected, data).await
    }
    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        let keys: Vec<_> = keys.iter().map(|key| self.key(key)).collect();
        self.store.delete_batch(&keys).await
    }
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        let after = after.map(|key| self.key(key));
        let mut entries = self.store.list(&self.key(prefix), after.as_deref(), limit).await?;
        for entry in &mut entries {
            entry.key.drain(..self.prefix.len());
        }
        Ok(entries)
    }
    async fn server_time_ms(&self) -> Result<u64> {
        self.store.server_time_ms().await
    }
}
