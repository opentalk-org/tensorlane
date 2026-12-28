//! `KernelStorage`: verified reads through slab, peers and object stores, and writes of immutable objects.
use std::collections::HashMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Error, Map, Result, invalid, raw_hash, runtime};
use tl_objects::{ByteStream, ObjectRouter, Objects, Payload};
use tl_types::{BlobGen, CasToken, Extent, OriginId, PagePtr, RawHash};

use crate::pack::Pack;
use crate::slab::Slab;
use crate::span::{Span, check_name};
use crate::{
    PackWriter, PeerFetcher, SlabTier, Storage, StorageConfig, TreeDiffStream, TreeEdit, TreePage, TreeScans,
    TreeStream, blob, btree,
};

/// Objects read at once by one call. Stores bound their own connections.
const PARALLEL_OBJECTS: usize = 16;
/// Extents up to this size are read whole from the slab or a peer to serve a stream.
const STREAM_FROM_SLAB: usize = 4 << 20;

/// Storage kernel over one local store and any number of read-only origins. Cheap to clone.
#[derive(Clone)]
pub struct KernelStorage {
    shared: Arc<Shared>,
    /// Meaning of `PagePtr::origin_idx`.
    origins: Arc<[OriginId]>,
}

struct Shared {
    router: RwLock<ObjectRouter>,
    slab: Option<Slab>,
    peers: Option<Arc<dyn PeerFetcher>>,
    spool_dir: PathBuf,
}

impl KernelStorage {
    pub fn open(
        router: ObjectRouter,
        config: StorageConfig,
        peers: Option<Arc<dyn PeerFetcher>>,
    ) -> Result<Self> {
        let slab = Slab::open(&config.slab)?;
        let shared = Shared { router: RwLock::new(router), slab, peers, spool_dir: config.slab.dir };
        Ok(Self { shared: Arc::new(shared), origins: Arc::new([0]) })
    }

    /// Make an upstream store readable by every clone of this handle. Origin 0 stays the local store.
    pub fn register_origin(&self, origin: OriginId, store: Arc<dyn Objects>) -> Result<()> {
        if origin == 0 {
            return Err(invalid("origin 0 is the local store and cannot be replaced"));
        }
        self.shared.router.write().unwrap_or_else(PoisonError::into_inner).register(origin, store);
        Ok(())
    }

    /// The same storage reading trees of a commit with this origin table, where `PagePtr::origin_idx`
    /// indexes `origins`. The default table holds only the local store.
    pub fn with_origins(&self, origins: &[OriginId]) -> Self {
        Self { shared: self.shared.clone(), origins: origins.into() }
    }

    /// Read tree pages, those of one file with coalesced requests. Transfer and collection use it to find
    /// all pages of overlapping trees without reading a shared one twice.
    pub async fn tree_pages(&self, pages: &[PagePtr], tier: SlabTier) -> Result<Vec<TreePage>> {
        btree::read_pages(self, pages, tier).await
    }

    /// `tree_get` for many keys, each in the tree it comes with, with one round trip per level.
    pub async fn tree_get_batch(
        &self,
        lookups: &[(PagePtr, &[u8])],
        tier: SlabTier,
    ) -> Result<Vec<Option<Bytes>>> {
        btree::get_all(self, lookups, tier).await
    }

    /// `tree_scan` of several trees side by side, reading ahead in all of them with joint requests.
    pub fn tree_scans(
        &self,
        trees: impl IntoIterator<Item = (PagePtr, Range<Vec<u8>>)>,
        tier: SlabTier,
    ) -> TreeScans {
        TreeScans::new(self.clone(), trees, tier)
    }

    /// `tree_update` for several trees, whose new pages share one PUT. Returns the roots in order.
    pub async fn tree_update_batch(
        &self,
        updates: &[(Option<&PagePtr>, &[TreeEdit])],
    ) -> Result<Vec<PagePtr>> {
        btree::update(self, updates).await
    }

    pub(crate) fn origin(&self, index: u16) -> Result<OriginId> {
        let origin = self.origins.get(usize::from(index)).copied();
        origin.ok_or_else(|| invalid(format!("page origin {index} is not in the commit's origin table")))
    }

    fn objects(&self, origin: OriginId) -> Result<Arc<dyn Objects>> {
        self.shared.router.read().unwrap_or_else(PoisonError::into_inner).get(origin).cloned()
    }

    pub(crate) fn local(&self) -> Arc<dyn Objects> {
        self.shared.router.read().unwrap_or_else(PoisonError::into_inner).local().clone()
    }

    /// Read spans in caller order. Repeated spans are read once and share their bytes.
    pub(crate) async fn fetch(&self, spans: Vec<Span>, tier: SlabTier) -> Result<Vec<Bytes>> {
        let (mut distinct, mut known) = (Vec::with_capacity(spans.len()), HashMap::new());
        let mut places = Vec::with_capacity(spans.len());
        for span in &spans {
            places.push(*known.entry(span).or_insert_with(|| {
                distinct.push(span.clone());
                distinct.len() - 1
            }));
        }
        let found = self.fetch_distinct(distinct.into(), tier).await?;
        places.into_iter().zip(&spans).map(|(i, span)| found[i].clone().ok_or_else(|| unread(span))).collect()
    }

    async fn fetch_distinct(&self, spans: Arc<[Span]>, tier: SlabTier) -> Result<Vec<Option<Bytes>>> {
        let mut found = self.nearby(&spans, tier).await?;
        let mut objects: Map<(OriginId, &str), Vec<usize>> = Map::new();
        for i in missing(&found) {
            objects.entry((spans[i].origin, spans[i].key.as_str())).or_default().push(i);
        }
        let reads = objects.into_values().map(|picks| self.fetch_object(spans.clone(), picks, tier));
        let reads: Vec<_> = reads.collect();
        let mut reads = stream::iter(reads).buffer_unordered(PARALLEL_OBJECTS);
        while let Some(bodies) = reads.try_next().await? {
            for (i, data) in bodies {
                found[i] = Some(data);
            }
        }
        Ok(found)
    }

    /// Look in the slab and then at peers.
    async fn nearby(&self, spans: &Arc<[Span]>, tier: SlabTier) -> Result<Vec<Option<Bytes>>> {
        let mut found = self.cached(spans.clone(), tier).await?;
        let Some(peers) = &self.shared.peers else { return Ok(found) };
        let wanted = missing(&found).into_iter().filter_map(|i| Some((i, spans[i].extent()?)));
        let (picks, extents): (Vec<_>, Vec<_>) = wanted.unzip();
        // Peers only save object reads. One that fails or sends wrong bytes counts as a miss.
        if !extents.is_empty()
            && let Ok(replies) = peers.fetch(&extents).await
        {
            let replies = picks.into_iter().zip(replies).filter_map(|(i, data)| Some((i, data?)));
            for (i, data) in self.verified(spans.clone(), replies.collect(), tier).await? {
                found[i] = data;
            }
        }
        Ok(found)
    }

    /// Read ranges of one object with coalesced requests.
    async fn fetch_object(
        &self,
        spans: Arc<[Span]>,
        picks: Vec<usize>,
        tier: SlabTier,
    ) -> Result<Vec<(usize, Bytes)>> {
        let Span { origin, ref key, .. } = spans[picks[0]];
        let ranges: Vec<_> = picks.iter().map(|&i| spans[i].offset..spans[i].end()).collect();
        let bodies = self.objects(origin)?.get_ranges(key, &ranges, None).await?;
        if bodies.len() != picks.len() {
            return Err(runtime(format!("{key}: store returned {} of {} ranges", bodies.len(), picks.len())));
        }
        let bodies = picks.into_iter().zip(bodies).collect();
        let corrupt = || runtime(format!("{key}: content does not match its BLAKE3 hash"));
        let checked = self.verified(spans.clone(), bodies, tier).await?;
        checked.into_iter().map(|(i, data)| Ok((i, data.ok_or_else(corrupt)?))).collect()
    }

    /// Hash each body, drop it if it is wrong and offer it to the slab otherwise.
    async fn verified(
        &self,
        spans: Arc<[Span]>,
        bodies: Vec<(usize, Bytes)>,
        tier: SlabTier,
    ) -> Result<Vec<(usize, Option<Bytes>)>> {
        let shared = self.shared.clone();
        let check = move |(i, data): (usize, Bytes)| {
            let hash = spans[i].verify(&data);
            if let (Some(slab), Some(hash)) = (&shared.slab, hash) {
                slab.admit(&spans[i], &data, hash, tier);
            }
            (i, hash.map(|_| data))
        };
        blocking(move || Ok(bodies.into_iter().map(check).collect())).await
    }

    /// Offer pages that this process just stored to the slab.
    pub(crate) async fn write_through(&self, pages: Vec<(Span, Bytes, RawHash)>) -> Result<()> {
        if self.shared.slab.is_none() {
            return Ok(());
        }
        let shared = self.shared.clone();
        blocking(move || {
            for (span, data, hash) in pages {
                shared.slab.iter().for_each(|slab| slab.write_through(&span, &data, hash));
            }
            Ok(())
        })
        .await
    }

    async fn cached(&self, spans: Arc<[Span]>, tier: SlabTier) -> Result<Vec<Option<Bytes>>> {
        let shared = self.shared.clone();
        let find = move |span: &Span| match &shared.slab {
            _ if span.len == 0 => span.verify(&[]).map(|_| Bytes::new()),
            Some(slab) => slab.get(span, tier),
            None => None,
        };
        if self.shared.slab.is_none() || tier == SlabTier::Bypass {
            return Ok(spans.iter().map(find).collect());
        }
        blocking(move || Ok(spans.iter().map(find).collect())).await
    }

    /// Stream `range` of a span: pieces from the slab while they are cached, then the rest of the object
    /// with one request.
    async fn stream_pieces(&self, span: Span, range: Range<usize>) -> Result<ByteStream> {
        let (store, span) = (self.clone(), Arc::new(span));
        let (first, at) = store.stream_part(&span, range.clone()).await?;
        let rest = stream::try_unfold(at, move |at| {
            let (store, span) = (store.clone(), span.clone());
            async move {
                if at == range.end {
                    Ok(None)
                } else {
                    store.stream_part(&span, at..range.end).await.map(Some)
                }
            }
        });
        Ok(Box::pin(first.chain(rest.try_flatten())))
    }

    /// Stream the start of `range`, and say where that part ends.
    async fn stream_part(&self, span: &Arc<Span>, range: Range<usize>) -> Result<(ByteStream, usize)> {
        if self.shared.slab.is_some() && !range.is_empty() {
            let (shared, span, start) = (self.shared.clone(), span.clone(), range.start);
            let find = move || Ok(shared.slab.as_ref().and_then(|slab| slab.get_piece(&span, start)));
            if let Some((piece, data)) = blocking(find).await? {
                let end = piece.end.min(range.end);
                let data = data.slice(start - piece.start..end - piece.start);
                return Ok((Box::pin(stream::iter([Ok(data)])), end));
            }
        }
        let within = span.offset + range.start as u64..span.offset + range.end as u64;
        let source = self.objects(span.origin)?.get_stream(&span.key, Some(within), None).await?;
        Ok((source, range.end))
    }
}

fn missing(found: &[Option<Bytes>]) -> Vec<usize> {
    (0..found.len()).filter(|&i| found[i].is_none()).collect()
}

fn unread(span: &Span) -> Error {
    runtime(format!("{}: bytes {}..{} were not read", span.key, span.offset, span.end()))
}

/// Run file access and hashing of large values off the async threads.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(runtime)?
}

fn hex(hash: &RawHash) -> String {
    blake3::Hash::from_bytes(*hash).to_hex().to_string()
}

fn commit_key(hash: &str) -> Result<String> {
    if hash.len() != 64 || !hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(invalid(format!("invalid commit hash {hash:?}")));
    }
    Ok(format!("commits/{hash}.cbor"))
}

#[async_trait]
impl Storage for KernelStorage {
    async fn read(&self, extents: &[Extent]) -> Result<Vec<Bytes>> {
        self.read_with_tier(extents, SlabTier::default()).await
    }

    async fn read_with_tier(&self, extents: &[Extent], tier: SlabTier) -> Result<Vec<Bytes>> {
        let spans = extents.iter().map(Span::new).collect::<Result<_>>()?;
        self.fetch(spans, tier).await
    }

    async fn read_stream(&self, extent: &Extent, range: Option<Range<u64>>) -> Result<ByteStream> {
        let span = Span::new(extent)?;
        let Range { start, end } = range.unwrap_or(0..extent.len);
        if start > end || end > extent.len {
            return Err(invalid(format!("byte range {start}..{end} outside {} bytes", extent.len)));
        }
        let (start, end) = (start as usize, end as usize);
        if span.len <= STREAM_FROM_SLAB
            && let Some(data) =
                self.nearby(&[span.clone()].into(), SlabTier::default()).await?.pop().flatten()
        {
            return Ok(Box::pin(stream::iter([Ok(data.slice(start..end))])));
        }
        let whole = (start, end) == (0, span.len);
        let source = self.stream_pieces(span, start..end).await?;
        Ok(if whole { blob::verified(source, extent.clone()) } else { source })
    }

    fn pack(&self, scope: &str) -> Box<dyn PackWriter> {
        Box::new(Pack::new(scope, self.local()))
    }

    async fn put_blob(&self, scope: &str, generation: BlobGen, data: Payload) -> Result<Extent> {
        check_name("blob scope", scope)?;
        if generation == 0 || generation >= 1 << 48 {
            return Err(invalid(format!("blob generation {generation} is not a nonzero 48-bit number")));
        }
        let (hash, len, data) = blob::hashed(data, &self.shared.spool_dir).await?;
        let key = format!("blobs/{scope}/{}-{generation}.blob", hex(&hash));
        self.local().put(&key, data).await?;
        Ok(Extent { origin: 0, key, offset: 0, len, hash })
    }

    async fn put_commit(&self, commit_hash: &str, cbor: Bytes) -> Result<CasToken> {
        let key = commit_key(commit_hash)?;
        if hex(&raw_hash(&cbor)) != commit_hash {
            return Err(invalid(format!("commit content does not have the hash {commit_hash}")));
        }
        let objects = self.local();
        if let Some(token) = objects.put_if_absent(&key, cbor.clone()).await? {
            return Ok(token);
        }
        // Another writer, or this one before a lost reply, stored it already.
        match objects.get(&key).await? {
            Some((stored, token)) if stored == cbor => Ok(token),
            _ => Err(runtime(format!("{key}: conflicts with the stored object"))),
        }
    }

    async fn get_commit(&self, origin: OriginId, commit_hash: &str) -> Result<Option<Bytes>> {
        let key = commit_key(commit_hash)?;
        let Some((cbor, _)) = self.objects(origin)?.get(&key).await? else { return Ok(None) };
        if hex(&raw_hash(&cbor)) != commit_hash {
            return Err(runtime(format!("{key}: content does not match its BLAKE3 hash")));
        }
        Ok(Some(cbor))
    }

    async fn tree_get(&self, root: &PagePtr, key: &[u8]) -> Result<Option<Bytes>> {
        Ok(self.tree_get_batch(&[(*root, key)], SlabTier::default()).await?.pop().flatten())
    }

    fn tree_scan(&self, root: &PagePtr, range: Range<Vec<u8>>) -> TreeStream {
        let scans = self.tree_scans([(*root, range)], SlabTier::default());
        Box::pin(stream::try_unfold(scans, |mut scans| async move {
            Ok(scans.next().await?.pop().flatten().map(|entry| (entry, scans)))
        }))
    }

    fn tree_diff(&self, a: Option<&PagePtr>, b: Option<&PagePtr>) -> TreeDiffStream {
        btree::diff(self.clone(), a, b)
    }

    async fn tree_update(&self, root: Option<&PagePtr>, edits: &[TreeEdit]) -> Result<PagePtr> {
        let root = btree::update(self, &[(root, edits)]).await?.pop();
        root.ok_or_else(|| runtime("tree update wrote no root"))
    }
}
