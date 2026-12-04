//! Covered-fragment high-water-mark cursor and 1→N per-parent early cutoff.

use crate::engine::Sink;
use crate::stamp;
use arrow_array::RecordBatch;
use fg_logic::keys;
use fg_model::Result;
use fg_model::ids::{FileId, RowAddr, TableId};
use fg_model::record::File;
use fg_store::objstore::Store;
use std::collections::{BTreeMap, BTreeSet};

/// Tracks the contiguous covered prefix (`<= hwm`) plus any non-contiguous covered tail fragments.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CoveredCursor {
    hwm: Option<FileId>,
    tail: BTreeSet<FileId>,
}

impl CoveredCursor {
    /// Builds a cursor from sorted `live` fragment IDs and a sorted subset `covered` in O(log F).
    pub(crate) fn from_sorted(live: &[FileId], covered: &[FileId]) -> CoveredCursor {
        let mut lo = 0usize;
        let mut hi = covered.len().min(live.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if live[mid] == covered[mid] {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let hwm = lo.checked_sub(1).map(|i| live[i]);
        let tail = covered[lo..].iter().copied().collect();
        CoveredCursor { hwm, tail }
    }

    /// Builds a cursor from sorted `live` fragments and a `covered` set (subset of `live`).
    pub(crate) fn from_set(live: &[FileId], covered: &BTreeSet<FileId>) -> CoveredCursor {
        if live.is_empty() || covered.is_empty() {
            return CoveredCursor::default();
        }
        if covered.len() == live.len() {
            return CoveredCursor { hwm: live.last().copied(), tail: BTreeSet::new() };
        }
        if covered.len() + 1 == live.len() && live.last().is_some_and(|f| !covered.contains(f)) {
            let hwm = live.len().checked_sub(2).map(|i| live[i]);
            return CoveredCursor { hwm, tail: BTreeSet::new() };
        }
        let sorted: Vec<FileId> = covered.iter().copied().collect();
        CoveredCursor::from_sorted(live, &sorted)
    }

    #[cfg(test)]
    pub(crate) fn hwm(&self) -> Option<FileId> {
        self.hwm
    }

    /// O(1) for the contiguous covered prefix; O(log |tail|) for non-contiguous tail fragments.
    pub(crate) fn is_covered(&self, file: FileId) -> bool {
        self.hwm.is_some_and(|h| file <= h) || self.tail.contains(&file)
    }

    /// Index of the first fragment in sorted `live` strictly above `hwm` — O(log F).
    pub(crate) fn first_uncovered_idx(&self, live: &[FileId]) -> usize {
        self.hwm.map_or(0, |h| live.partition_point(|&f| f <= h))
    }

    /// Uncovered fragments in sorted `live`, skipping the covered prefix in O(log F).
    pub(crate) fn uncovered(&self, live: &[FileId]) -> Vec<FileId> {
        let start = self.first_uncovered_idx(live);
        live[start..].iter().copied().filter(|f| !self.tail.contains(f)).collect()
    }

    /// Returns false in O(1) when all sorted `live` fragments are <= `hwm`.
    pub(crate) fn has_uncovered(&self, live: &[FileId]) -> bool {
        if live.is_empty() {
            return false;
        }
        if self.hwm.is_some_and(|h| *live.last().expect("non-empty") <= h) {
            return false;
        }
        let start = self.first_uncovered_idx(live);
        live[start..].iter().any(|f| !self.tail.contains(f))
    }

    /// Marks `file` as covered and advances `hwm` across any newly contiguous suffix in sorted `live`.
    #[allow(dead_code)]
    pub(crate) fn advance(&mut self, file: FileId, live: &[FileId]) {
        if self.hwm.is_some_and(|h| file <= h) {
            return;
        }
        self.tail.insert(file);
        let mut idx = self.first_uncovered_idx(live);
        while let Some(&next) = live.get(idx) {
            if self.tail.remove(&next) {
                self.hwm = Some(next);
                idx += 1;
            } else {
                break;
            }
        }
    }
}

/// Sorted, deduplicated live fragment IDs of `table` from `files`.
pub(crate) fn live_fragments(files: &[File], table: TableId) -> Vec<FileId> {
    let mut frags: Vec<FileId> = files
        .iter()
        .filter(|f| f.table_id == table && f.retired.is_none() && f.id == f.fragment)
        .map(|f| f.id)
        .collect();
    frags.sort_unstable();
    frags.dedup();
    frags
}

/// Prior stored children of a 1→N parent being re-run, used for content-hash early cutoff.
#[derive(Clone, Debug)]
pub(crate) struct Prior {
    pub(crate) hash: [u8; 32],
    pub(crate) addrs: Vec<u64>,
}

/// Buffers a re-running parent's newly emitted chunks up to `CHUNK_BYTES` to compare content hash.
pub(crate) struct Held {
    pub(crate) prior: Prior,
    pub(crate) chunks: Vec<(u64, RecordBatch)>,
    rows: usize,
    bytes: usize,
}

impl Held {
    pub(crate) fn new(prior: Prior) -> Held {
        Held { prior, chunks: vec![], rows: 0, bytes: 0 }
    }

    /// Buffers a chunk. Returns `true` if early cutoff is impossible or memory cap exceeded.
    pub(crate) fn push(&mut self, first: u64, rows: RecordBatch) -> bool {
        self.rows += rows.num_rows();
        self.bytes += stamp::bytes(&rows);
        self.chunks.push((first, rows));
        self.rows > self.prior.addrs.len() || self.bytes > stamp::CHUNK_BYTES
    }

    /// Drops buffered child rows at or after child index `from` (mid-call retry reconciliation).
    pub(crate) fn void_from(&mut self, from: u64) {
        let mut kept = Vec::with_capacity(self.chunks.len());
        (self.rows, self.bytes) = (0, 0);
        for (first, batch) in std::mem::take(&mut self.chunks) {
            if first >= from {
                continue;
            }
            let keep = ((from - first) as usize).min(batch.num_rows());
            let batch = if keep < batch.num_rows() { batch.slice(0, keep) } else { batch };
            self.rows += batch.num_rows();
            self.bytes += stamp::bytes(&batch);
            kept.push((first, batch));
        }
        self.chunks = kept;
    }

    /// Returns `true` iff the buffered output has the exact same row count and user-column content hash.
    pub(crate) fn matches(&self, n: u64) -> Result<bool> {
        if n as usize != self.prior.addrs.len() {
            return Ok(false);
        }
        let batches: Vec<&RecordBatch> = self.chunks.iter().map(|(_, b)| b).collect();
        Ok(content_hash(&batches)? == self.prior.hash)
    }
}

pub(crate) fn is_system_col(name: &str) -> bool {
    matches!(name, "_rowaddr" | "_pos" | "_id" | "_parent") || name.starts_with("__fg_")
}

/// Deterministic BLAKE3 content hash over user columns (excluding system columns), independent of
/// chunk boundaries and column ordering.
pub(crate) fn content_hash(batches: &[&RecordBatch]) -> Result<[u8; 32]> {
    let mut cols: Vec<String> = batches
        .iter()
        .find(|b| b.num_rows() > 0)
        .or_else(|| batches.first())
        .map(|b| {
            let mut names: Vec<String> =
                b.schema().fields().iter().map(|f| f.name().clone()).filter(|n| !is_system_col(n)).collect();
            names.sort();
            names
        })
        .unwrap_or_default();
    cols.dedup();
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(cols.len() as u64).to_le_bytes());
    for name in &cols {
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name.as_bytes());
    }
    let mut total_rows = 0u64;
    for batch in batches {
        let n = batch.num_rows();
        if n == 0 {
            continue;
        }
        total_rows += n as u64;
        let col_keys: Vec<Vec<fg_model::ids::Key>> = cols
            .iter()
            .map(|name| {
                let col = batch
                    .column_by_name(name)
                    .ok_or_else(|| fg_model::Error::Invalid(format!("child batch missing column {name}")))?;
                keys::value_keys(col.as_ref())
            })
            .collect::<Result<_>>()?;
        for r in 0..n {
            for col in &col_keys {
                hasher.update(&col[r].0);
            }
        }
    }
    hasher.update(&total_rows.to_le_bytes());
    Ok(*hasher.finalize().as_bytes())
}

/// Computes `Prior` content hashes for each parent's stored child row addresses in a single batched take.
pub(crate) async fn prior_hashes(
    store: &Store,
    (t, v): (TableId, u64),
    groups: &[Vec<u64>],
) -> Result<Vec<Option<Prior>>> {
    let total: usize = groups.iter().map(Vec::len).sum();
    if total == 0 {
        return Ok(vec![None; groups.len()]);
    }
    let schema = arrow_schema::Schema::from(&store.manifest(t, v).await?.schema);
    let mut user_cols: Vec<String> =
        schema.fields().iter().map(|f| f.name().clone()).filter(|n| !is_system_col(n)).collect();
    user_cols.sort();
    if user_cols.is_empty() {
        let mut out = Vec::with_capacity(groups.len());
        for addrs in groups {
            if addrs.is_empty() {
                out.push(None);
            } else {
                let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(addrs.len()));
                let empty = RecordBatch::try_new_with_options(
                    std::sync::Arc::new(arrow_schema::Schema::empty()),
                    vec![],
                    &opts,
                )?;
                let hash = content_hash(&[&empty])?;
                out.push(Some(Prior { hash, addrs: addrs.clone() }));
            }
        }
        return Ok(out);
    }
    let all_addrs: Vec<RowAddr> =
        groups.iter().flat_map(|g| g.iter().map(|&a| RowAddr::new(FileId(a >> 32), a as u32))).collect();
    let col_refs: Vec<&str> = user_cols.iter().map(String::as_str).collect();
    let taken = fg_store::tables::take(store, t, v, &all_addrs, &col_refs).await?;
    let mut out = Vec::with_capacity(groups.len());
    let mut offset = 0usize;
    for addrs in groups {
        let len = addrs.len();
        if len == 0 {
            out.push(None);
            continue;
        }
        let slice = taken.slice(offset, len);
        offset += len;
        let hash = content_hash(&[&slice])?;
        out.push(Some(Prior { hash, addrs: addrs.clone() }));
    }
    Ok(out)
}

/// Voids `addrs` in `sink` (deduped through `gone`); returns true if any row was newly voided.
pub(crate) fn void_addrs(addrs: &[u64], gone: &mut BTreeSet<u64>, sink: &mut Sink) -> bool {
    let mut by_file: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
    let mut any = false;
    for &a in addrs {
        if gone.insert(a) {
            by_file.entry(FileId(a >> 32)).or_default().push(a as u32);
            any = true;
        }
    }
    by_file.into_iter().for_each(|(f, offs)| sink.void(f, offs));
    any
}

/// Filters `fragments` using `cursor` (O(log F) prefix skip when sorted) or `skip`, plus `voided`.
pub(crate) fn filter_fragments(
    fragments: Vec<FileId>,
    dealt: bool,
    cursor: Option<&CoveredCursor>,
    skip: &BTreeSet<FileId>,
    voided: impl Fn(FileId) -> bool,
) -> Vec<FileId> {
    if dealt {
        return vec![];
    }
    if let Some(c) = cursor.filter(|_| fragments.is_sorted()) {
        c.uncovered(&fragments).into_iter().filter(|&f| !voided(f)).collect()
    } else {
        fragments.into_iter().filter(|&f| !skip.contains(&f) && !voided(f)).collect()
    }
}

/// Pushes a chunk into `fill`, flushing to `sink` if full and returning any newly placed chunks.
pub(crate) async fn push_chunk(
    (fill, since): (&mut crate::parents::Fill, &mut Option<std::time::Instant>),
    parent: (fg_model::ids::Pos, fg_model::ids::Key, fg_model::formats::Row),
    first: u64,
    rows: RecordBatch,
    sink: &mut Sink,
) -> Result<Vec<(fg_model::ids::Pos, crate::parents::Placed)>> {
    let mut placed = vec![];
    if !fill.fits(&rows) {
        *since = None;
        placed.extend(fill.flush(sink).await?);
    }
    *since = since.or_else(|| Some(std::time::Instant::now()));
    if fill.push(parent, first, rows)? {
        *since = None;
        placed.extend(fill.flush(sink).await?);
    }
    Ok(placed)
}

pub(crate) fn check_task(done: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    done.unwrap_or_else(|e| {
        if e.is_cancelled() {
            Ok(())
        } else {
            Err(fg_model::Error::Failed(format!("a parent task failed: {e}")))
        }
    })
}

pub(crate) fn expand_inputs(
    spec: &crate::expand::Spec,
    unstored: &[crate::cell::Column<'static>],
) -> Vec<crate::engine::InputSpec> {
    let mut leaves = vec![];
    stamp::leaves(&spec.params, &mut leaves);
    let computed: BTreeSet<&str> = unstored.iter().map(|c| c.stage.column.as_str()).collect();
    unstored.iter().for_each(|c| stamp::leaves(&c.stage.params, &mut leaves));
    let columns = [crate::cell::ADDR, "_id", "_pos"]
        .into_iter()
        .chain(leaves.into_iter().map(|l| l.0).filter(|n| !computed.contains(n)))
        .map(String::from)
        .collect();
    vec![crate::engine::InputSpec { table: spec.over, ordered: true, columns }]
}

pub(crate) fn under(rank: Option<i64>, p: fg_model::ids::Pos) -> fg_model::ids::Pos {
    rank.map_or(p.clone(), |k| fg_model::ids::Pos([&[k][..], &p.0].concat()))
}

pub(crate) fn void_chunks(chunks: &mut [crate::parents::Placed], from: u64, sink: &mut Sink) {
    for (first, file, off, n) in chunks {
        let gone: Vec<u32> = (0..*n).filter(|o| *first + *o as u64 >= from).map(|o| *off + o).collect();
        *n -= gone.len() as u32;
        if !gone.is_empty() {
            sink.void(*file, gone);
        }
    }
}

/// Voids `held`'s prior stored children, notifies downstream, and drains `held.chunks` into `fill`.
pub(crate) async fn bail_held(
    held: Held,
    parent: (fg_model::ids::Pos, fg_model::ids::Key, fg_model::formats::Row),
    (fill, since): (&mut crate::parents::Fill, &mut Option<std::time::Instant>),
    gone: &mut BTreeSet<u64>,
    sink: &mut Sink,
) -> Result<Vec<(fg_model::ids::Pos, crate::parents::Placed)>> {
    if void_addrs(&held.prior.addrs, gone, sink) {
        sink.downstream(fg_model::wire::Msg::Void(vec![fg_model::ids::PosRange::children(parent.0.clone())]))
            .await;
    }
    let mut placed = vec![];
    for (first, rows) in held.chunks {
        placed.extend(push_chunk((fill, since), parent.clone(), first, rows, sink).await?);
    }
    Ok(placed)
}
