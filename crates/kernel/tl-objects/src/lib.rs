//! Domain-agnostic immutable object I/O and multi-bucket routing (`LocalObjects`, `S3Objects`, `ObjectRouter`).
#![forbid(unsafe_code)]

use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_core::Stream;
use tl_core::{Error, Map, Result, raw_hash};
use tl_run::StoreId;
use tl_types::{CasToken, OriginId};

/// Stream of immutable byte chunks.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// Write payload: buffered bytes (`<= 32 MiB`) or streaming multipart (`> 32 MiB`).
pub enum Payload {
    Bytes(Bytes),
    Stream { len: u64, stream: ByteStream },
}

/// Object head metadata returned by `Objects::head`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub len: u64,
    pub token: CasToken,
}

/// Object listing entry returned by paginated `Objects::list`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectEntry {
    pub key: String,
    pub len: u64,
    pub modified_ms: u64,
}

/// Local disk store configuration (`LocalObjects`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalObjectsConfig {
    pub root: PathBuf,
    pub lock_dir: PathBuf,
    pub store_id: StoreId,
}

/// Cloud S3/R2/GCS HTTP/2 client configuration (`S3Objects`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3ObjectsConfig {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub max_streams: usize,
}

/// Immutable byte storage with conditional writes and server-clock reads.
#[async_trait]
pub trait Objects: Send + Sync {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>>;
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>>;
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream>;
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken>;
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>>;
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>>;
    /// Delete up to 1,000 keys per call (S3/R2 batch delete with `Content-MD5`).
    async fn delete_batch(&self, keys: &[String]) -> Result<u64>;
    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>>;
    /// Authoritative provider clock (HTTP `Date`) for clock-skew-safe fenced TTL GC.
    async fn server_time_ms(&self) -> Result<u64>;
}

/// Multi-bucket object router keyed by content-addressed `OriginId` (`0` = local store).
#[derive(Clone)]
pub struct ObjectRouter {
    origins: Map<OriginId, Arc<dyn Objects>>,
}

impl ObjectRouter {
    pub fn new(local: Arc<dyn Objects>) -> Self {
        let mut origins = Map::new();
        origins.insert(0, local);
        Self { origins }
    }

    /// Derive a stable nonzero `OriginId` from a canonical upstream URL.
    pub fn origin_id(url: &str) -> OriginId {
        let hash = raw_hash(url.as_bytes());
        let id = u64::from_le_bytes(hash[0..8].try_into().unwrap_or([0; 8]));
        if id == 0 { 1 } else { id }
    }

    pub fn register(&mut self, origin: OriginId, store: Arc<dyn Objects>) {
        self.origins.insert(origin, store);
    }

    pub fn local(&self) -> &Arc<dyn Objects> {
        self.origins.get(&0).expect("local origin 0 always registered")
    }

    pub fn get(&self, origin: OriginId) -> Result<&Arc<dyn Objects>> {
        self.origins.get(&origin).ok_or_else(|| Error::NotFound(format!("unknown object origin {origin}")))
    }
}
