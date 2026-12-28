//! Domain-agnostic storage kernel: `.pk` packs, refcounted NVMe slab cache, and generic CoW B+Tree over `.mpk` pages.
#![forbid(unsafe_code)]

use std::ops::Range;
use std::path::PathBuf;
use std::pin::Pin;

use async_trait::async_trait;
use bytes::Bytes;
use futures_core::Stream;
use tl_core::Result;
use tl_objects::{ByteStream, Payload};
use tl_run::StoreId;
use tl_types::{BlobGen, CasToken, Extent, OriginId, PackId, PagePtr, RawHash};

/// Ordered stream of `(key, value)` pairs from `Storage::tree_scan`.
pub type TreeStream = Pin<Box<dyn Stream<Item = Result<(Bytes, Bytes)>> + Send>>;

/// One key difference emitted by `Storage::tree_diff`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeDiffItem {
    pub key: Bytes,
    pub left: Option<Bytes>,
    pub right: Option<Bytes>,
}

/// Ordered diff stream between two CoW B+Tree roots (skipping identical subtrees in O(1)).
pub type TreeDiffStream = Pin<Box<dyn Stream<Item = Result<TreeDiffItem>> + Send>>;

/// Key mutation submitted to `Storage::tree_update` (`value: None` deletes the key).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeEdit {
    pub key: Vec<u8>,
    pub value: Option<Bytes>,
}

/// Durable metadata returned when a `PackWriter` finishes flushing a `.pk` object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackOutput {
    pub pack_id: PackId,
    pub scope: String,
    pub key: String,
    pub extents: Vec<Extent>,
    pub total_bytes: u64,
}

/// Per-store NVMe ring slab cache settings (`~/.cache/tensorlane/slab/<store_id>/`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlabConfig {
    pub dir: PathBuf,
    pub store_id: StoreId,
    pub max_bytes: u64,
    pub ring_files: usize,
    pub segment_bytes: usize,
}

/// Storage kernel tuning parameters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageConfig {
    pub slab: SlabConfig,
    pub pack_target_bytes: usize,
    pub inline_threshold_bytes: usize,
}

/// Peer read hook implemented by `tl-mesh` and injected by `tl-engine` (avoids `kernel <-> engine` cycles).
#[async_trait]
pub trait PeerFetcher: Send + Sync {
    async fn fetch(&self, extents: &[Extent]) -> Result<Vec<Option<Bytes>>>;
}

/// Streaming pack assembler bundling immutable chunks into a 32–64 MiB `.pk` file.
#[async_trait]
pub trait PackWriter: Send {
    fn pack_id(&self) -> PackId;
    fn push(&mut self, bytes: Bytes, hash: RawHash) -> Result<Extent>;
    async fn finish(self: Box<Self>) -> Result<PackOutput>;
}

/// Packed extent I/O, NVMe slab lookup, and generic CoW B+Tree operations.
#[async_trait]
pub trait Storage: Send + Sync {
    /// Read immutable extents via local NVMe slab -> optional `PeerFetcher` -> `ObjectRouter`.
    async fn read(&self, extents: &[Extent]) -> Result<Vec<Bytes>>;
    async fn read_stream(&self, extent: &Extent, range: Option<Range<u64>>) -> Result<ByteStream>;
    fn pack(&self, scope: &str) -> Box<dyn PackWriter>;
    async fn put_blob(&self, scope: &str, generation: BlobGen, data: Payload) -> Result<Extent>;
    async fn put_commit(&self, commit_hash: &str, cbor: Bytes) -> Result<CasToken>;
    async fn get_commit(&self, origin: OriginId, commit_hash: &str) -> Result<Option<Bytes>>;

    async fn tree_get(&self, root: &PagePtr, key: &[u8]) -> Result<Option<Bytes>>;
    fn tree_scan(&self, root: &PagePtr, range: Range<Vec<u8>>) -> TreeStream;
    fn tree_diff(&self, a: Option<&PagePtr>, b: Option<&PagePtr>) -> TreeDiffStream;
    async fn tree_update(&self, root: Option<&PagePtr>, edits: &[TreeEdit]) -> Result<PagePtr>;
}
