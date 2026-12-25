//! Disposable value index (docs/storage.md, "Value reuse").
//!
//! Entries are `(argument digest, canonical key bytes, one-row result)`. New
//! entries form an L0 segment carried inside the next result pack (see
//! `pending`), so recording costs no extra PUT. The catalog keeps one bounded
//! record per segment (see `records`), never per row: its digest range, a membership filter, its
//! chunk directory and results of at most 32 bytes inline. A probe checks the
//! filters first, so absent keys cost no request; inline hits cost none
//! either. Other candidates resolve to chunks, read in one coalesced, verified
//! range request per pack, with exact key bytes checked. While probes pay
//! off, many L0 segments are merged into hash-range shards whose directories
//! live in footers read lazily. Losing any part of the index costs time only:
//! a missing or unreadable chunk is a miss, never an error.
mod entries;
mod inline;
pub(crate) mod pending;
pub(crate) mod records;
pub(crate) mod segment;

use crate::{Owner, payload::payload_location};
use arrow_array::RecordBatch;
use bytes::Bytes;
use entries::{decode_batch, level, unknown};
use futures::future::BoxFuture;
use pending::PENDING;
pub(crate) use pending::PendingValues;
pub(crate) use records::value_segments;
use segment::{Directory, Inline, Row, ValueSegment, chunk_for};
use std::sync::{Arc, Mutex};
use tl_core::{Error, Map, Result};
use tl_db::{Relation, decode};
use tl_pack::{References, ValueEntry, ValueLookup};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

/// Compaction is considered once an operation has more L0 segments.
const SEGMENTS: usize = 16;
/// Without paying probes, the oldest segments beyond this are dropped.
const UNPAID: usize = 4 * SEGMENTS;
/// Decoded chunks and footers retained per index handle (one job).
const RETAINED: usize = 64 << 20;

impl<S: ObjectStore + Clone + Send + Sync> ValueLookup for ValueIndex<S> {
    fn probe<'a>(
        &'a self,
        op: &'a str,
        queries: &'a [(String, Vec<u8>)],
    ) -> BoxFuture<'a, Result<Vec<Option<RecordBatch>>>> {
        Box::pin(self.probe_all(op, queries))
    }
    fn record<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.record_all(op, entries))
    }
    fn commit<'a>(&'a self, op: &'a str, entries: &'a [ValueEntry]) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Some(level) = level(op, entries) else { return Ok(()) };
            // Not through the shared buffer, which another job may discard.
            let mut pack = Vec::new();
            let mut segments = Vec::new();
            for (segment, items) in ValueSegment::build_all(&level.rows, level.inline, level.schema, false)? {
                pack.extend(items);
                segments.push((level.op.clone(), segment));
            }
            if !pack.is_empty() {
                self.store.upload("tables", &pack, false).await?;
            }
            self.store.register_values(segments)
        })
    }
    fn flush(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(self.store.flush_values())
    }
    fn measured<'a>(&'a self, op: &'a str) -> BoxFuture<'a, Result<Option<u64>>> {
        Box::pin(async move { self.store.read(|tx, _| tx.get(Relation::ValueSegment, &records::cost(op))) })
    }
    fn remember<'a>(&'a self, op: &'a str, ns: u64) -> BoxFuture<'a, Result<()>> {
        Box::pin(
            async move { self.store.write(|tx, _| tx.put(Relation::ValueSegment, &records::cost(op), &ns)) },
        )
    }
}

#[derive(Default)]
struct Loaded {
    chunks: Map<ArtifactId, Arc<Vec<Row>>>,
    footers: Map<ArtifactId, Arc<Directory>>,
    bytes: usize,
}

/// A job's view of the index: chunks and footers read once and retained.
#[derive(Clone)]
pub struct ValueIndex<S> {
    store: Owner<S>,
    loaded: Arc<Mutex<Loaded>>,
}

impl<S: ObjectStore + Clone> ValueIndex<S> {
    pub fn new(store: Owner<S>) -> Self {
        Self { store, loaded: Arc::default() }
    }

    /// One result per query, in order. Grants are rechecked for every batch.
    async fn probe_all(&self, op: &str, queries: &[(String, Vec<u8>)]) -> Result<Vec<Option<RecordBatch>>> {
        let mut found = vec![None; queries.len()];
        if queries.is_empty() {
            return Ok(found);
        }
        self.store.check_grants()?;
        let (segments, partial) =
            self.store.read(|tx, _| Ok((value_segments(tx, op)?, records::is_partial(tx, op)?)))?;
        // Newest first: a later segment never contradicts an earlier one,
        // but it is likelier to be loaded already.
        let mut candidates: Vec<(usize, usize)> = Vec::new();
        for (q, (digest, key)) in queries.iter().enumerate() {
            for (s, segment) in segments.iter().enumerate().rev() {
                if !segment.may_contain(digest) {
                    continue;
                }
                if let Ok(at) = segment.inline.binary_search_by(|r| r.0.as_str().cmp(digest))
                    && segment.inline[at].1 == *key
                    && let Some(schema) = inline::schema(&segment.schema)
                    && let Some(batch) = inline::decode(&schema, &segment.inline[at].2)
                {
                    found[q] = Some(batch);
                    break;
                }
                candidates.push((q, s));
            }
        }
        candidates.retain(|(q, _)| found[*q].is_none());
        // Footers first (compacted shards), then every needed chunk, each
        // phase in one coalesced read.
        let footers: Vec<_> = candidates.iter().filter_map(|(_, s)| segments[*s].footer.clone()).collect();
        self.load_footers(footers).await?;
        let mut wanted = Vec::new();
        let mut placed = Vec::with_capacity(candidates.len());
        let mut lost = vec![partial; queries.len()];
        for &(q, s) in &candidates {
            let directory = self.directory(&segments[s])?;
            lost[q] |= directory.is_none();
            let chunk = directory.and_then(|d| chunk_for(&d, &queries[q].0).cloned());
            if let Some(id) = &chunk {
                wanted.push(id.clone());
            }
            placed.push((q, chunk));
        }
        self.load_chunks(wanted).await?;
        for (q, chunk) in placed {
            let Some(id) = chunk else { continue };
            if found[q].is_some() {
                continue;
            }
            let rows = self.loaded.lock().map_err(|_| Error::PlanStale)?.chunks.get(&id).cloned();
            let Some(rows) = rows else {
                lost[q] = true;
                continue;
            };
            let (digest, key) = &queries[q];
            if let Ok(at) = rows.binary_search_by(|row| row.0.as_str().cmp(digest))
                && rows[at].1 == *key
            {
                found[q] = Some(decode_batch(&rows[at].2).unwrap_or_else(unknown));
            }
        }
        self.drop_collected(&mut found)?;
        let hits = found.iter().flatten().filter(|batch| batch.num_rows() > 0).count();
        self.store.values.record(queries.len(), hits);
        for (batch, _) in found.iter_mut().zip(lost).filter(|(batch, lost)| batch.is_none() && *lost) {
            *batch = Some(unknown());
        }
        self.store.check_grants()?;
        Ok(found)
    }

    /// A result only names its large values. Collection may have removed them
    /// since, and then the result has to be computed again.
    fn drop_collected(&self, found: &mut [Option<RecordBatch>]) -> Result<()> {
        let mut refs = References::default();
        let mut named = Vec::new();
        for (q, batch) in found.iter().enumerate() {
            for column in batch.iter().flat_map(RecordBatch::columns) {
                named.extend(refs.insert_column(column)?.into_iter().map(|slot| (q, slot)));
            }
        }
        if named.is_empty() {
            return Ok(());
        }
        let hints = self.store.read(|tx, f| crate::blob_hints(&refs, tx, f.id()))?;
        for (q, slot) in named {
            if hints[slot].is_none() {
                found[q] = Some(unknown());
            }
        }
        Ok(())
    }

    /// Queue an L0 segment for the next result pack, then keep the
    /// operation's segment count bounded.
    async fn record_all(&self, op: &str, entries: &[ValueEntry]) -> Result<()> {
        let Some(level) = level(op, entries) else { return Ok(()) };
        if self.store.values.push(level)? {
            self.store.flush_values().await?;
        }
        self.maintain(op).await
    }

    /// Merge segments into hash-range shards while probes pay off (at least
    /// one hit per four probed keys); otherwise drop the oldest beyond a cap.
    async fn maintain(&self, op: &str) -> Result<()> {
        let count = self.store.read(|tx, _| records::keys(tx, op).map(|l| l.len()))?;
        if count <= SEGMENTS {
            return Ok(());
        }
        let paying = {
            let mut state = self.store.values.0.lock().map_err(|_| Error::PlanStale)?;
            let paying = state.probes > 0 && state.hits * 4 >= state.probes;
            if paying {
                (state.probes, state.hits) = (0, 0);
            }
            paying
        };
        if paying {
            return self.compact(op).await;
        }
        if count > UNPAID {
            self.store.write(|tx, _| records::trim(tx, op, 2 * SEGMENTS))?;
        }
        Ok(())
    }

    /// Replace the listed segments by shards. Segments registered meanwhile
    /// are appended after them and stay.
    async fn compact(&self, op: &str) -> Result<()> {
        let listed = self.store.read(|tx, _| records::entries(tx, op))?;
        let (keys, segments): (Vec<String>, Vec<ValueSegment>) = listed.into_iter().unzip();
        let footers = segments.iter().filter_map(|s| s.footer.clone()).collect();
        self.load_footers(footers).await?;
        let mut partial = false;
        let mut ids = Vec::new();
        for segment in &segments {
            match self.directory(segment)? {
                Some(directory) => ids.extend(directory.iter().map(|(_, id)| id.clone())),
                None => partial = true,
            }
        }
        let chunks = self.read(ids.clone()).await?;
        partial |= ids.iter().any(|id| !chunks.contains_key(id));
        let mut rows: Vec<Row> = Vec::new();
        for body in chunks.values() {
            match decode::<Vec<Row>>(body) {
                Ok(chunk) => rows.extend(chunk),
                Err(_) => partial = true,
            }
        }
        let schema =
            segments.iter().find(|s| !s.schema.is_empty()).map(|s| s.schema.clone()).unwrap_or_default();
        partial |= segments.iter().any(|s| !s.inline.is_empty() && s.schema != schema);
        let mut inline: Vec<Inline> =
            segments.iter().filter(|s| s.schema == schema).flat_map(|s| s.inline.iter().cloned()).collect();
        for list in [&mut rows, &mut inline] {
            list.sort_by(|a, b| a.0.cmp(&b.0));
            list.dedup_by(|a, b| a.0 == b.0);
        }
        let mut shards = Vec::new();
        let mut pack: Vec<(ArtifactId, Bytes)> = Vec::new();
        let mut size = 0;
        for shard in 0..16u8 {
            let prefix = |d: &String| d.as_bytes().first() == Some(&b"0123456789abcdef"[shard as usize]);
            let shard_rows: Vec<Row> = rows.iter().filter(|r| prefix(&r.0)).cloned().collect();
            let shard_inline: Vec<Inline> = inline.iter().filter(|r| prefix(&r.0)).cloned().collect();
            if shard_rows.is_empty() && shard_inline.is_empty() {
                continue;
            }
            for (segment, items) in ValueSegment::build_all(&shard_rows, shard_inline, schema.clone(), true)?
            {
                for item in items {
                    size += item.1.len();
                    pack.push(item);
                    if size > PENDING {
                        self.store.upload("tables", &std::mem::take(&mut pack), false).await?;
                        size = 0;
                    }
                }
                shards.push(segment);
            }
        }
        self.store.upload("tables", &pack, false).await?;
        self.store.write(|tx, _| {
            if records::replace(tx, op, &keys, &shards)? && partial {
                records::mark_partial(tx, op)?;
            }
            Ok(())
        })
    }

    fn directory(&self, segment: &ValueSegment) -> Result<Option<Arc<Directory>>> {
        match &segment.footer {
            None => Ok(Some(Arc::new(segment.directory.clone()))),
            Some(id) => Ok(self.loaded.lock().map_err(|_| Error::PlanStale)?.footers.get(id).cloned()),
        }
    }

    async fn load_footers(&self, mut ids: Vec<ArtifactId>) -> Result<()> {
        {
            let loaded = self.loaded.lock().map_err(|_| Error::PlanStale)?;
            ids.retain(|id| !loaded.footers.contains_key(id));
        }
        for (id, body) in self.read(ids).await? {
            if let Ok(directory) = decode::<Directory>(&body) {
                let mut loaded = self.loaded.lock().map_err(|_| Error::PlanStale)?;
                if loaded.bytes + body.len() <= RETAINED {
                    loaded.bytes += body.len();
                    loaded.footers.insert(id, Arc::new(directory));
                }
            }
        }
        Ok(())
    }

    async fn load_chunks(&self, mut ids: Vec<ArtifactId>) -> Result<()> {
        {
            let loaded = self.loaded.lock().map_err(|_| Error::PlanStale)?;
            ids.retain(|id| !loaded.chunks.contains_key(id));
        }
        for (id, body) in self.read(ids).await? {
            if let Ok(rows) = decode::<Vec<Row>>(&body) {
                let mut loaded = self.loaded.lock().map_err(|_| Error::PlanStale)?;
                // Past the budget a chunk is still used for this probe.
                loaded.bytes += body.len();
                if loaded.bytes > RETAINED {
                    loaded.chunks.clear();
                    loaded.bytes = body.len();
                }
                loaded.chunks.insert(id, Arc::new(rows));
            }
        }
        Ok(())
    }

    /// Verified bytes of every artifact still located, in one coalesced read.
    async fn read(&self, mut ids: Vec<ArtifactId>) -> Result<Map<ArtifactId, Bytes>> {
        ids.sort();
        ids.dedup();
        if ids.is_empty() {
            return Ok(Map::new());
        }
        let located = self.store.read(|tx, _| {
            Ok(ids
                .iter()
                .filter_map(|id| Some((id.clone(), payload_location(tx, id).ok()?)))
                .collect::<Vec<_>>())
        })?;
        let locations: Vec<_> = located.iter().map(|(_, l)| l.clone()).collect();
        let Ok(bodies) = self.store.ranges(&locations).await else { return Ok(Map::new()) };
        Ok(located.into_iter().map(|(id, _)| id).zip(bodies).collect())
    }
}

#[cfg(test)]
mod tests;
