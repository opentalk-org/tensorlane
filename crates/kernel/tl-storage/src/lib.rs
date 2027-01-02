//! Domain-agnostic storage kernel: `.pk` packs, refcounted NVMe slab cache, and generic CoW B+Tree over `.mpk` pages.
#![forbid(unsafe_code)]

mod blob;
mod btree;
mod pack;
mod slab;
mod span;
mod storage;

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

pub use btree::TreeScans;
pub use pack::{PackTrailerEntry, pack_has_only, read_pack_trailer};
pub use storage::KernelStorage;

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

/// One page of a tree, for callers that visit every page of many trees once.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TreePage {
    Internal(Vec<PagePtr>),
    Leaf(Vec<(Bytes, Bytes)>),
}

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
/// `max_bytes: 0` turns the cache off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlabConfig {
    pub dir: PathBuf,
    pub store_id: StoreId,
    pub max_bytes: u64,
    pub ring_files: usize,
    pub segment_bytes: usize,
}

/// How a read may use the slab cache, derived from the `persist` ladder.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SlabTier {
    /// `temp`: neither look up nor admit.
    Bypass,
    /// `auto` and `store`: admit on the second read.
    #[default]
    Demand,
    /// `disk`: admit on the first read and evict last.
    Pin,
}

/// Storage kernel settings. `tl-tables` decides what goes into a pack and how large packs get.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageConfig {
    pub slab: SlabConfig,
}

/// Peer read hook implemented by `tl-mesh` and injected by `tl-engine` (avoids `kernel <-> engine` cycles).
#[async_trait]
pub trait PeerFetcher: Send + Sync {
    async fn fetch(&self, extents: &[Extent]) -> Result<Vec<Option<Bytes>>>;
}

/// Pack assembler bundling up to 4,096 immutable chunks into a 32–64 MiB `.pk` file. `push` takes the
/// chunk's BLAKE3 hash from the caller and checks it only in debug builds. A wrong one makes the chunk unreadable.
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
    /// `read` with a cache admission hint. A store without a slab cache has nothing to admit.
    async fn read_with_tier(&self, extents: &[Extent], _tier: SlabTier) -> Result<Vec<Bytes>> {
        self.read(extents).await
    }
    /// Stream `range` within the extent, or all of it, looking in the same places as `read`. Only a full
    /// read can check the content of an object, and it fails after the last chunk on a mismatch.
    async fn read_stream(&self, extent: &Extent, range: Option<Range<u64>>) -> Result<ByteStream>;
    /// Start a pack. An invalid scope fails the first `push`.
    fn pack(&self, scope: &str) -> Box<dyn PackWriter>;
    async fn put_blob(&self, scope: &str, generation: BlobGen, data: Payload) -> Result<Extent>;
    /// Create `commits/<commit_hash>.cbor`, where `commit_hash` is the hex BLAKE3 of `cbor`. Idempotent.
    async fn put_commit(&self, commit_hash: &str, cbor: Bytes) -> Result<CasToken>;
    async fn get_commit(&self, origin: OriginId, commit_hash: &str) -> Result<Option<Bytes>>;

    async fn tree_get(&self, root: &PagePtr, key: &[u8]) -> Result<Option<Bytes>>;
    /// Entries with `range.start <= key < range.end` in key order. An empty `range.end` is unbounded.
    fn tree_scan(&self, root: &PagePtr, range: Range<Vec<u8>>) -> TreeStream;
    /// Keys whose values differ, in key order. `None` is an empty tree.
    fn tree_diff(&self, a: Option<&PagePtr>, b: Option<&PagePtr>) -> TreeDiffStream;
    /// Apply `edits` (the last one of a key wins) and write all new pages with one PUT. Returns `root`
    /// itself when nothing changes. An empty tree has an empty leaf as its root.
    async fn tree_update(&self, root: Option<&PagePtr>, edits: &[TreeEdit]) -> Result<PagePtr>;
}
