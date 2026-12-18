//! Physical object reads, conditional writes, multipart uploads and deletion.
//! Storage providers own connections, retries and object I/O.
#![forbid(unsafe_code)]
use std::ops::Range;
use tl_core::Result;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMeta {
    pub key: String,
    pub etag: String,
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
    fn delete(&mut self, objects: &[ObjectMeta]) -> impl Future<Output = Result<()>> + Send;
}

pub struct Part {
    pub number: u32,
    pub etag: String,
}

pub trait Multipart: Send + Sync {
    fn upload(&self, number: u32, bytes: &[u8]) -> impl Future<Output = Result<Part>> + Send;
    fn complete(self, parts: Vec<Part>) -> impl Future<Output = Result<ObjectMeta>> + Send;
    fn abort(self) -> impl Future<Output = Result<()>> + Send;
}

mod local;
pub use local::{Local, LocalDelete, LocalUpload, Traffic};
