//! Physical object reads, conditional writes, multipart uploads and deletion.
//! Storage providers own connections, retries and object I/O.
#![forbid(unsafe_code)]
use reqwest::{Client, header::HeaderValue};
use std::ops::Range;
use std::time::Duration;
use tl_core::{Result, invalid, runtime};
mod external;
pub use external::{Body as RemoteBody, RemoteInput};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub etag: String,
    /// Immutable provider version, distinct from a possibly repeated content ETag.
    pub generation: Option<String>,
    pub size: u64,
    pub modified_s: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Condition {
    Any,
    Absent,
    Match(String),
}

pub struct Read<'a> {
    pub key: &'a str,
    pub range: Option<Range<u64>>,
    pub if_match: Option<&'a str>,
}

impl Read<'_> {
    /// Validate against the provider's metadata for this response. The adapter
    /// must still apply if_match to the read itself to prevent a race.
    pub fn matches(&self, meta: &ObjectMeta, received: u64) -> bool {
        if self.key != meta.key || self.if_match.is_some_and(|tag| tag != meta.etag) {
            return false;
        }
        match &self.range {
            None => received == meta.size,
            Some(r) => r.start < r.end && r.end <= meta.size && received == r.end - r.start,
        }
    }
}

/// Read grants cannot write. Half-open ranges refer to the requested ETag.
/// Changes or truncated ranges fail instead of returning mixed versions.
///
/// ```compile_fail,E0599
/// use tl_storage::{Condition, ObjectReader, ObjectWriter};
/// fn write(reader: &impl ObjectReader) {
///     reader.put("key", &[], Condition::Any);
/// }
/// ```
pub trait ObjectReader: Send + Sync {
    fn head(&self, key: &str) -> impl Future<Output = Result<ObjectMeta>> + Send;
    fn get(&self, request: Read<'_>) -> impl Future<Output = Result<Vec<u8>>> + Send;
    fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<ObjectMeta>>> + Send;
}

pub trait ObjectWriter: Send + Sync {
    fn put(
        &self,
        key: &str,
        bytes: &[u8],
        condition: Condition,
    ) -> impl Future<Output = Result<ObjectMeta>> + Send;
}

/// Providers implement these capabilities separately. Ordinary writers do not
/// get an owner-only deletion grant.
pub trait ObjectStore: ObjectReader + ObjectWriter {
    type Upload: Multipart;
    /// The owner signs scoped transfers and reconciles interrupted R2 uploads.
    fn r2(&self) -> Result<&R2> {
        Err(tl_core::invalid("remote execution requires R2 payloads"))
    }
    /// Public provider and region, independent of credentials and bucket.
    fn zone(&self) -> String {
        if self.namespace().is_none() {
            "disk".into()
        } else {
            self.r2().map_or_else(|_| "remote".into(), |bucket| bucket.zone())
        }
    }
    /// Stable non-secret bucket location. Local payloads move with the catalog.
    fn namespace(&self) -> Option<&str>;
    fn begin(&self, key: &str, condition: Condition) -> impl Future<Output = Result<Self::Upload>> + Send;
}

/// Only the exclusive maintenance adapter receives this capability.
/// Implementations must reject changed versions and report partial failures.
///
/// ```compile_fail,E0599
/// use tl_storage::{ObjectStore, ObjectDeleter};
/// fn delete(provider: &mut impl ObjectStore) {
///     provider.delete(&[]);
/// }
/// ```
pub trait ObjectDeleter {
    fn namespace(&self) -> Option<&str>;
    /// Bytes removed by this call, excluding already absent objects.
    fn delete(&mut self, objects: &[ObjectMeta]) -> impl Future<Output = Result<u64>> + Send;
}

pub struct Part {
    pub number: u32,
    pub etag: String,
}

pub trait Multipart: Send + Sync {
    /// Resumable providers require an acknowledged prefix before the next PUT.
    fn ordered(&self) -> bool {
        false
    }
    /// Identifier for provider-side parts that outlive the uploading process.
    fn recovery_id(&self) -> Option<&str> {
        None
    }
    fn upload(&self, number: u32, bytes: &[u8]) -> impl Future<Output = Result<Part>> + Send;
    fn complete(self, parts: Vec<Part>) -> impl Future<Output = Result<ObjectMeta>> + Send;
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}

mod local;
pub use local::{Local, LocalUpload, Traffic};

/// Never derived from a reader, writer or a cloned provider.
pub struct Delete(Provider);
mod r2;
pub use r2::{Bucket, BucketKeys, R2, R2Upload, Unversioned};

/// Concurrent object-storage requests per owner. A request moves at most one object, part
/// or range per round trip, so at 200 ms throughput scales with requests in flight. Each
/// caller bounds its own fan-out and buffers; this only caps their sum.
pub const OWNER_REQUESTS: usize = 32;
mod provider;
pub use provider::{Provider, Upload};

fn http_client(concurrency: usize) -> Result<Client> {
    Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120))
        .pool_max_idle_per_host(concurrency)
        .build()
        .map_err(|_| runtime("cannot create HTTP client"))
}

fn tag_value(tag: &str) -> Result<HeaderValue> {
    if tag.len() < 3
        || tag.len() > 256
        || !tag.starts_with('"')
        || !tag.ends_with('"')
        || !tag[1..tag.len() - 1].bytes().all(|c| c.is_ascii_graphic() && c != b'"')
    {
        return Err(invalid("invalid strong ETag"));
    }
    HeaderValue::from_str(tag).map_err(|_| invalid("invalid strong ETag"))
}
