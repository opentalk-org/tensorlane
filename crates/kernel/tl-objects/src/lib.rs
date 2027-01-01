//! Domain-agnostic immutable object I/O and multi-bucket routing (`LocalObjects`, `S3Objects`, `HttpObjects`,
//! `ObjectRouter`).
#![forbid(unsafe_code)]

mod http;
mod inputs;
mod keys;
mod local;
mod pieces;
mod ranges;
mod s3;
mod tally;

use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_core::Stream;
use futures_util::stream;
use tl_core::{Error, Map, Result, raw_hash, runtime};
use tl_types::{CasToken, OriginId};

use self::pieces::Pieces;

pub use aws_credential_types::Credentials;
pub use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
pub use http::HttpObjects;
pub use inputs::InputFiles;
pub use keys::{check_key, check_prefix};
pub use local::{LocalObjects, LocalObjectsConfig};
pub use ranges::{RangePlan, coalesce_ranges};
pub use s3::{Provider, S3Objects, S3ObjectsConfig};
pub use tally::Tally;

/// Stream of immutable byte chunks.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;

/// Write payload: buffered bytes or a stream of exactly `len` bytes. Cloud stores upload either as
/// one PUT up to 32 MiB and as multipart above.
pub enum Payload {
    Bytes(Bytes),
    Stream { len: u64, stream: ByteStream },
}

impl Payload {
    pub(crate) fn len(&self) -> u64 {
        match self {
            Self::Bytes(data) => data.len() as u64,
            Self::Stream { len, .. } => *len,
        }
    }

    pub(crate) fn into_stream(self) -> ByteStream {
        match self {
            Self::Bytes(data) => Box::pin(stream::iter([Ok(data)])),
            Self::Stream { stream, .. } => stream,
        }
    }

    /// Buffer the whole payload, or fail if a stream does not have its declared length.
    pub(crate) async fn into_bytes(self) -> Result<Bytes> {
        match self {
            Self::Bytes(data) => Ok(data),
            Self::Stream { len, stream } => {
                let mut pieces = Pieces::new(stream);
                let data = pieces.take(usize::try_from(len).map_err(runtime)?).await?;
                pieces.finish().await?;
                Ok(data)
            }
        }
    }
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

/// Immutable byte storage with conditional writes and server-clock reads.
///
/// Reads of a missing key fail with `NotFound`, reads whose `if_match` no longer holds with `PlanStale`.
/// Pass `if_match` to read several ranges of a mutable object from one version.
#[async_trait]
pub trait Objects: Send + Sync {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>>;
    /// Read a small object together with its token in a single request.
    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>>;
    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>>;
    /// Stream `range`, or the whole object. An empty range only checks the version.
    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream>;
    /// Unconditional write. Never mix with conditional writes on the same key.
    async fn put(&self, key: &str, data: Payload) -> Result<CasToken>;
    /// Create `key`, or return `None` when it already exists. After a lost reply both conditional writes
    /// can also return `None` for a write that took effect, so read the key again before deciding.
    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>>;
    /// The same for a payload of any size, as durable as one of `put`. Every store that takes streams does this
    /// without keeping all of a large one in memory. Others inherit this.
    async fn put_payload_if_absent(&self, key: &str, data: Payload) -> Result<Option<CasToken>> {
        self.put_if_absent(key, data.into_bytes().await?).await
    }
    /// Replace the version `expected`, or return `None` when it is no longer current.
    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>>;
    /// Delete any number of keys (cloud stores send 1,000 per request with `Content-MD5`). Returns how
    /// many are now absent, which includes keys that never existed because S3 cannot tell them apart.
    async fn delete_batch(&self, keys: &[String]) -> Result<u64>;
    /// Up to `limit` keys after `after` in byte order. Fewer than `limit` entries end the listing.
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
