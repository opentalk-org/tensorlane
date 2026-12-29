//! Reuse of equal values across runs. Entries are split by hash into 256 buckets of sorted segments, whose
//! filters and fences live in the unit cache tree, so that a miss reads no segment at all.
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::{Deserialize, Serialize};
use tl_core::{Map, Result, digest, raw_hash, runtime};
use tl_refs::{RefKeys, RefState};
use tl_storage::{SlabTier, Storage, TreeEdit};
use tl_types::{Extent, PagePtr, RawHash, decode_cbor, encode_cbor};
use uuid::Uuid;

use crate::blocks::pack_bytes;
use crate::manifest::entry::{decode, encode};
use crate::manifest::put;
use crate::store::TableStore;
use crate::{ReuseHit, ReuseQuery};

/// Starts the keys of reuse segments. Unit keys are hexadecimal.
const PREFIX: u8 = b'r';

/// Whether an entry of the cache tree belongs to a reuse segment rather than to a unit.
pub(crate) fn is_segment(key: &[u8]) -> bool {
    key.first() == Some(&PREFIX)
}
const FENCE_ENTRIES: usize = 64;
/// Keeps a filter within 4 KiB.
const SEGMENT_ENTRIES: usize = 3_200;
const FILTER_BITS: usize = 10;
const FILTER_PROBES: u64 = 7;
/// Segments of a bucket before they are merged.
const MAX_SEGMENTS: usize = 16;
const BUCKET_READS: usize = 32;
/// Buckets this close are scanned together. Alone, each would read the pages it shares with the next.
const BUCKET_GAP: u8 = 8;
const CAS_ATTEMPTS: usize = 5;

/// Body of `refs/cache/units`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheRef {
    pub root: PagePtr,
}

/// Index entry of one segment, keyed by bucket and time.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Segment {
    object: Extent,
    #[serde(serialize_with = "as_bytes")]
    filter: Vec<u8>,
    fences: Vec<Fence>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Fence {
    first: RawHash,
    offset: u64,
    len: u64,
    hash: RawHash,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Page {
    extents: Vec<Extent>,
    /// Key, extent number and row, sorted by key.
    entries: Vec<(RawHash, u32, u64)>,
}

/// Encode as a byte string even when empty.
fn as_bytes<S: serde::Serializer>(value: &[u8], to: S) -> std::result::Result<S::Ok, S::Error> {
    to.serialize_bytes(value)
}

fn entry_key(op_hash: &str, answer_mark: &str, input: &RawHash) -> Result<RawHash> {
    let key = digest("reuse-v1", [op_hash.as_bytes(), answer_mark.as_bytes(), input]);
    Ok(*blake3::Hash::from_hex(key).map_err(runtime)?.as_bytes())
}

/// Filter bits of a key, by double hashing its own bytes.
fn probes(key: &RawHash, bits: u64) -> impl Iterator<Item = u64> {
    let half = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| key[at + i]));
    let (a, b) = (half(8), half(16) | 1);
    (0..FILTER_PROBES).map(move |i| a.wrapping_add(i.wrapping_mul(b)) % bits)
}

impl Segment {
    fn build(entries: &[(RawHash, (Extent, u64))]) -> Result<(Self, Bytes)> {
        let mut filter = vec![0; (entries.len() * FILTER_BITS).div_ceil(8)];
        for (key, _) in entries {
            for bit in probes(key, filter.len() as u64 * 8) {
                filter[bit as usize / 8] |= 1 << (bit % 8);
            }
        }
        let (mut data, mut fences) = (Vec::new(), Vec::new());
        for chunk in entries.chunks(FENCE_ENTRIES) {
            let mut page = Page::default();
            for (key, (extent, row)) in chunk {
                let known = page.extents.iter().position(|known| known == extent);
                let number = known.unwrap_or_else(|| {
                    page.extents.push(extent.clone());
                    page.extents.len() - 1
                });
                page.entries.push((*key, number as u32, *row));
            }
            let page = encode(&page)?;
            let (offset, len) = (data.len() as u64, page.len() as u64);
            fences.push(Fence { first: chunk[0].0, offset, len, hash: raw_hash(&page) });
            data.extend_from_slice(&page);
        }
        Ok((Self { object: Extent::default(), filter, fences }, data.into()))
    }

    /// The page that holds `key` if any does.
    fn find(&self, key: &RawHash) -> Option<Extent> {
        let set = |bit: u64| self.filter[bit as usize / 8] >> (bit % 8) & 1 == 1;
        let after = self.fences.partition_point(|fence| fence.first <= *key);
        let known = !self.filter.is_empty() && probes(key, self.filter.len() as u64 * 8).all(set);
        let fence = self.fences.get(after.checked_sub(1)?)?;
        known.then(|| self.page(fence))
    }

    fn page(&self, fence: &Fence) -> Extent {
        let Fence { offset, len, hash, .. } = *fence;
        Extent { offset: self.object.offset + offset, len, hash, ..self.object.clone() }
    }
}

/// A part of the reuse index. It can go into any pack of the scope, also into one with the values it lists.
pub struct ReuseSegment {
    key: Vec<u8>,
    segment: Segment,
    pub data: Bytes,
    pub hash: RawHash,
}

impl ReuseSegment {
    fn listed(self, object: Extent) -> Result<TreeEdit> {
        put(self.key, &Segment { object, ..self.segment })
    }
}

/// Index entries for results, which `TableStore::list_reuse` lists once everything is durable.
pub fn reuse_segments(op_hash: &str, answer_mark: &str, hits: &[ReuseHit]) -> Result<Vec<ReuseSegment>> {
    let mut entries = Map::new();
    for ReuseHit { input_hash, extent, row_idx } in hits {
        entries.insert(entry_key(op_hash, answer_mark, input_hash)?, (extent.clone(), *row_idx));
    }
    build_segments(entries)
}

fn build_segments(entries: Map<RawHash, (Extent, u64)>) -> Result<Vec<ReuseSegment>> {
    let entries: Vec<_> = entries.into_iter().collect();
    let id = Uuid::now_v7().as_u128();
    let mut segments = Vec::new();
    for bucket in entries.chunk_by(|(a, _), (b, _)| a[0] == b[0]) {
        for (part, entries) in (0_u32..).zip(bucket.chunks(SEGMENT_ENTRIES)) {
            let (segment, data) = Segment::build(entries)?;
            let hash = raw_hash(&data);
            let key = [&[PREFIX, entries[0].0[0]], &id.to_be_bytes()[..], &part.to_be_bytes()].concat();
            segments.push(ReuseSegment { key, segment, data, hash });
        }
    }
    Ok(segments)
}

impl TableStore {
    /// Remember where the results for these inputs are stored. The index is only an accelerator: `false`
    /// means that other writers kept changing it and the values will be computed again.
    pub async fn record_reuse(
        &self,
        scope: &str,
        op_hash: &str,
        answer_mark: &str,
        hits: &[ReuseHit],
    ) -> Result<bool> {
        let segments = reuse_segments(op_hash, answer_mark, hits)?;
        let edits = self.write_segments(scope, segments).await?;
        self.list(scope, edits).await
    }

    /// `record_reuse` for segments that the caller has put into packs of its own.
    pub async fn list_reuse(&self, scope: &str, segments: Vec<(ReuseSegment, Extent)>) -> Result<bool> {
        let edits = segments.into_iter().map(|(segment, object)| segment.listed(object));
        self.list(scope, edits.collect::<Result<_>>()?).await
    }

    async fn list(&self, scope: &str, edits: Vec<TreeEdit>) -> Result<bool> {
        if edits.is_empty() {
            return Ok(true);
        }
        for _ in 0..CAS_ATTEMPTS {
            let (root, state) = self.cache_root().await?;
            let mut all = edits.clone();
            if let Some(root) = &root {
                all.extend(self.merge_buckets(scope, root, &edits).await?);
            }
            let root = self.storage.tree_update(root.as_ref(), &all).await?;
            let body = encode_cbor(&CacheRef { root })?;
            if self.refs.cas(RefKeys::cache_units(), state.token.as_ref(), Some(body.into())).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) async fn cache_root(&self) -> Result<(Option<PagePtr>, RefState)> {
        let state = self.refs.get(RefKeys::cache_units()).await?;
        let root = state.body.as_ref().map(|body| decode_cbor::<CacheRef>(body)).transpose()?;
        Ok((root.map(|cache| cache.root), state))
    }

    /// Store segments and return the tree edits that add them.
    async fn write_segments(&self, scope: &str, segments: Vec<ReuseSegment>) -> Result<Vec<TreeEdit>> {
        let bodies = segments.iter().map(|segment| (segment.data.clone(), segment.hash)).collect();
        let places = pack_bytes(self, scope, bodies).await?;
        segments.into_iter().zip(places).map(|(segment, (_, object))| segment.listed(object)).collect()
    }

    /// Join the segments of the buckets in `edits` that have too many.
    async fn merge_buckets(&self, scope: &str, root: &PagePtr, edits: &[TreeEdit]) -> Result<Vec<TreeEdit>> {
        let mut buckets: Vec<_> = edits.iter().map(|edit| edit.key[1]).collect();
        buckets.dedup();
        let mut found =
            stream::iter(buckets.into_iter().map(|b| self.segments(root, b, b)).collect::<Vec<_>>())
                .buffer_unordered(BUCKET_READS);
        let (mut merged, mut old) = (Map::new(), Vec::new());
        while let Some(segments) = found.try_next().await? {
            if segments.len() < MAX_SEGMENTS {
                continue;
            }
            // Oldest first, so that newer entries win.
            for (key, segment) in segments {
                for page in self.segment_pages(&segment, SlabTier::Demand).await? {
                    let extents = page.extents;
                    let entry = |(key, i, row): (RawHash, u32, u64)| {
                        Some((key, (extents.get(i as usize)?.clone(), row)))
                    };
                    merged.extend(page.entries.into_iter().filter_map(entry));
                }
                old.push(TreeEdit { key: key.into(), value: None });
            }
        }
        if merged.is_empty() {
            return Ok(old);
        }
        // The merged segments are older than the ones being added.
        let mut edits = self.write_segments(scope, build_segments(merged)?).await?;
        for edit in &mut edits {
            edit.key[2..18].fill(0);
        }
        old.extend(edits);
        Ok(old)
    }

    /// Segments of the buckets from `first` to `last`, each oldest first.
    async fn segments(&self, root: &PagePtr, first: u8, last: u8) -> Result<Vec<(Bytes, Segment)>> {
        let start = vec![PREFIX, first];
        let end = if last == u8::MAX { vec![PREFIX + 1] } else { vec![PREFIX, last + 1] };
        let entries = self.storage.tree_scan(root, start..end);
        entries.map(|entry| entry.and_then(|(key, value)| Ok((key, decode(&value)?)))).try_collect().await
    }

    async fn segment_pages(&self, segment: &Segment, tier: SlabTier) -> Result<Vec<Page>> {
        let pages: Vec<_> = segment.fences.iter().map(|fence| segment.page(fence)).collect();
        self.storage.read_with_tier(&pages, tier).await?.iter().map(|page| decode(page)).collect()
    }

    /// Data that a reuse segment in the unit cache tree keeps alive. `None` for entries of other kinds.
    pub(crate) async fn reuse_extents(
        &self,
        key: &[u8],
        value: &[u8],
        tier: SlabTier,
    ) -> Result<Option<Vec<Extent>>> {
        if !is_segment(key) {
            return Ok(None);
        }
        let segment: Segment = decode(value)?;
        let pages = self.segment_pages(&segment, tier).await?;
        let mut extents: Vec<_> = pages.into_iter().flat_map(|page| page.extents).collect();
        extents.push(segment.object);
        Ok(Some(extents))
    }

    pub(crate) async fn probe(&self, query: &ReuseQuery) -> Result<Vec<Option<ReuseHit>>> {
        let mut hits = vec![None; query.input_hashes.len()];
        let (Some(root), _) = self.cache_root().await? else { return Ok(hits) };
        let mut buckets: Map<u8, Vec<(usize, RawHash)>> = Map::new();
        for (i, input) in query.input_hashes.iter().enumerate() {
            let key = entry_key(&query.op_hash, &query.answer_mark, input)?;
            buckets.entry(key[0]).or_default().push((i, key));
        }
        let buckets: Vec<_> = buckets.into_iter().collect();
        let probes = buckets.chunk_by(|(a, _), (b, _)| b - a <= BUCKET_GAP).map(|run| {
            let root = &root;
            async move {
                let segments = self.segments(root, run[0].0, run[run.len() - 1].0).await?;
                let mut candidates = Vec::new();
                for (bucket, keys) in run {
                    let start = segments.partition_point(|(key, _)| key[1] < *bucket);
                    let own = segments[start..].iter().take_while(|(key, _)| key[1] == *bucket);
                    for (_, segment) in own {
                        let find = |(i, key): &(usize, RawHash)| Some((*i, *key, segment.find(key)?));
                        candidates.extend(keys.iter().filter_map(find));
                    }
                }
                Ok::<_, tl_core::Error>(candidates)
            }
        });
        let probes: Vec<_> = probes.collect();
        let candidates: Vec<_> = stream::iter(probes).buffered(BUCKET_READS).try_collect().await?;
        let candidates = candidates.concat();
        // Keys of one page share its read.
        let (mut numbers, mut extents) = (Map::new(), Vec::new());
        for (_, _, page) in &candidates {
            numbers.entry((&page.key, page.offset)).or_insert_with(|| {
                extents.push(page.clone());
                extents.len() - 1
            });
        }
        let pages = self.storage.read(&extents).await?;
        let pages: Vec<Page> = pages.iter().map(|page| decode(page)).collect::<Result<_>>()?;
        // Candidates run from the oldest segment to the newest one, which wins.
        for (i, key, page) in &candidates {
            let page = &pages[numbers[&(&page.key, page.offset)]];
            let Ok(at) = page.entries.binary_search_by_key(key, |entry| entry.0) else { continue };
            let (_, number, row_idx) = page.entries[at];
            let extent = page.extents.get(number as usize).cloned();
            let extent = extent.ok_or_else(|| runtime("malformed reuse segment"))?;
            hits[*i] = Some(ReuseHit { input_hash: query.input_hashes[*i], extent, row_idx });
        }
        Ok(hits)
    }
}
