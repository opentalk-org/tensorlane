//! `CellWriters` (spec 5.9-5.10, 7.11): per (table, fragment, op) this node writes, the cells,
//! rows done, and when the op file is written.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow::array::{Array, ArrayRef, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};
use fg_core::{Error, Result};
use fg_protocol::{FileRef, FragmentRef, Part, PartKind};
use fg_store::Store;
use fg_store::tables::columns::{
    internal_key_column, internal_recipe_column, is_internal,
};
use futures::{StreamExt, TryStreamExt};
use parking_lot::Mutex;

use crate::execution::util::{positions, take_rows, unify};

const INLINE_FILE: usize = 256 << 10;

type FileKey = (String, FragmentRef, String);

/// The op files of one lease, shared by its stages (`Ctx.cells`).
pub struct CellWriters {
    files: Mutex<BTreeMap<FileKey, CellFile>>,
    /// Row counts of fragments whose `FragmentEnd` came before their cells.
    ends: Mutex<HashMap<(String, FragmentRef), u64>>,
    /// Failed row counts preserved after completed fragments are evicted from `files`.
    failed_counts: Mutex<HashMap<(String, FragmentRef), u64>>,
    outputs: BTreeMap<String, SchemaRef>,
    datasets: BTreeMap<String, lance::Dataset>,
    commit_interval: Duration,
    budget_full: AtomicBool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum PosKey {
    Single(i64),
    Multi(Vec<i64>),
}

impl PosKey {
    fn from_slice(s: &[i64]) -> Self {
        if s.len() == 1 {
            PosKey::Single(s[0])
        } else {
            PosKey::Multi(s.to_vec())
        }
    }

    fn as_slice(&self) -> &[i64] {
        match self {
            PosKey::Single(v) => std::slice::from_ref(v),
            PosKey::Multi(v) => v.as_slice(),
        }
    }
}

impl PartialOrd for PosKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PosKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

#[derive(Default)]
struct CellFile {
    cells: Vec<RecordBatch>,
    bytes: u64,
    rows_done: u64,
    rows_total: Option<u64>,
    first_new_at: Option<Instant>,
    last_write: Duration,
    written_at: Option<Instant>,
    reader_waits: bool,
    failed: u64,
    /// Disjoint strictly-increasing batch intervals: `first_pos -> (last_pos, batch_idx)`.
    /// Tracks out-of-order batch completions in O(log batches) with zero per-row hashing.
    ranges: Option<BTreeMap<PosKey, (PosKey, usize)>>,
    /// True while every added batch arrived strictly after the previous maximum `_pos`.
    in_order: bool,
    /// Per-row `_pos` set, materialized lazily only when batches overlap or aren't monotonic.
    seen: Option<HashSet<PosKey>>,
}

enum CellOrder {
    InOrder,
    ByBatch(Vec<usize>),
    Dedup,
}

struct TakenCell {
    cells: Vec<RecordBatch>,
    rows_done: u64,
    rows_total: Option<u64>,
    order: CellOrder,
}

impl CellWriters {
    pub fn new(
        outputs: BTreeMap<String, SchemaRef>,
        datasets: BTreeMap<String, lance::Dataset>,
        commit_interval: Duration,
    ) -> CellWriters {
        let (files, ends, failed_counts, budget_full) = Default::default();
        CellWriters {
            files,
            ends,
            failed_counts,
            outputs,
            datasets,
            commit_interval,
            budget_full,
        }
    }

    pub fn add(&self, table: &str, fragment: FragmentRef, op: &str, cells: RecordBatch) {
        if cells.num_rows() == 0 {
            return;
        }
        let total = match fragment {
            FragmentRef::Id(id) => self
                .datasets
                .get(table)
                .and_then(|d| d.get_fragment(id as usize))
                .and_then(|f| f.metadata().physical_rows)
                .map(|n| n as u64),
            FragmentRef::Job { .. } => self
                .ends
                .lock()
                .get(&(table.to_string(), fragment))
                .copied(),
        };
        let mut files = self.files.lock();
        let f = files
            .entry((table.to_string(), fragment, op.to_string()))
            .or_insert_with(|| CellFile {
                rows_total: total,
                ranges: Some(BTreeMap::new()),
                in_order: true,
                ..Default::default()
            });
        f.bytes += crate::execution::util::batch_bytes(&cells) as u64;
        let failed = failed_rows(&cells);
        f.failed += failed;
        if failed > 0 {
            *self
                .failed_counts
                .lock()
                .entry((table.to_string(), fragment))
                .or_insert(0) += failed;
        }
        let batch_idx = f.cells.len();
        if let Some(seen) = &mut f.seen {
            extend_pos_keys(&cells, seen);
            f.rows_done = seen.len() as u64;
        } else if let Some(ranges) = &mut f.ranges
            && let Some((lo, hi)) = strictly_increasing_bounds(&cells)
            && !overlaps(ranges, &lo, &hi)
        {
            if let Some((_, (max_hi, _))) = ranges.last_key_value()
                && lo <= *max_hi
            {
                f.in_order = false;
            }
            ranges.insert(lo, (hi, batch_idx));
            f.rows_done += cells.num_rows() as u64;
        } else {
            let mut seen = HashSet::with_capacity(f.rows_done as usize + cells.num_rows());
            for b in &f.cells {
                extend_pos_keys(b, &mut seen);
            }
            extend_pos_keys(&cells, &mut seen);
            f.rows_done = seen.len() as u64;
            f.ranges = None;
            f.in_order = false;
            f.seen = Some(seen);
        }
        f.cells.push(cells);
        f.first_new_at.get_or_insert_with(Instant::now);
    }

    pub fn fragment_end(&self, table: &str, fragment: FragmentRef, rows: u64) {
        // Existing `Id` fragments have a fixed `physical_rows` from the dataset; a lease's
        // `FragmentEnd` counts only rows in this lease's partition slice, not the whole fragment.
        if matches!(fragment, FragmentRef::Id(_)) {
            return;
        }
        self.ends.lock().insert((table.to_string(), fragment), rows);
        let mut files = self.files.lock();
        files
            .iter_mut()
            .filter(|((t, fr, _), _)| t == table && *fr == fragment)
            .for_each(|(_, f)| f.rows_total = Some(rows));
    }

    pub fn reader_waits(&self, table: &str) {
        self.files
            .lock()
            .iter_mut()
            .filter(|((t, _, _), _)| t == table)
            .for_each(|(_, f)| f.reader_waits = true);
    }

    pub fn set_budget_full(&self, full: bool) {
        self.budget_full.store(full, Ordering::Relaxed);
    }

    pub fn failed(&self, table: &str, fragment: FragmentRef) -> u64 {
        self.failed_counts
            .lock()
            .get(&(table.to_string(), fragment))
            .copied()
            .unwrap_or(0)
    }

    /// The files due by spec 5.10, each a whole `OpFiles` part, with its rows when inline
    /// and any widened output schema.
    pub async fn due(
        &self,
        store: &Store,
        now: Instant,
        end: bool,
        only: Option<(&str, &str)>,
    ) -> Result<Vec<(Part, Option<RecordBatch>, Option<SchemaRef>)>> {
        let taken: Vec<(FileKey, TakenCell)> = {
            let files = self.files.lock();
            let ready = |k: &FileKey, f: &CellFile| {
                matches!(k.1, FragmentRef::Id(_))
                    || f.rows_total.is_some_and(|t| f.rows_done >= t)
                    || (end && f.rows_total.is_some() && f.rows_done > 0)
            };
            files
                .iter()
                .filter(|(k, _)| only.is_none_or(|(t, op)| k.0 == t && k.2 == op))
                .filter(|(k, f)| Self::is_due(f, now, end, self.commit_interval) && ready(k, f))
                .map(|(k, f)| {
                    (
                        k.clone(),
                        TakenCell {
                            cells: f.cells.clone(),
                            rows_done: f.rows_done,
                            rows_total: f.rows_total,
                            order: match (&f.ranges, f.in_order) {
                                (Some(_), true) => CellOrder::InOrder,
                                (Some(ranges), false) => CellOrder::ByBatch(
                                    ranges.values().map(|&(_, idx)| idx).collect(),
                                ),
                                (None, _) => CellOrder::Dedup,
                            },
                        },
                    )
                })
                .collect()
        };
        let outputs = futures::future::try_join_all(taken.into_iter().map(|(key, f)| async move {
            let started = Instant::now();
            let written_batches = f.cells.len();
            let was_complete = f.rows_total.is_some_and(|t| f.rows_done >= t);
            let (rows, partial) = self.whole(&key, &f).await?;
            let entry = {
                let (table, fragment, op) = &key;
                if partial
                    || (crate::execution::util::batch_bytes(&rows) < INLINE_FILE
                        && !self.budget_full.load(Ordering::Relaxed))
                {
                    let file = FileRef {
                        files: Vec::new(),
                        rows: rows.num_rows() as u64,
                        fragment: *fragment,
                        pos: None,
                    };
                    (op_part(table, file), Some(rows), None)
                } else {
                    let out = self
                        .outputs
                        .get(table)
                        .cloned()
                        .unwrap_or_else(|| rows.schema());
                    let (part, widened) =
                        Self::write(store, table, &out, *fragment, op, rows).await?;
                    (part, None, widened)
                }
            };
            Ok::<_, Error>((key, started.elapsed(), written_batches, was_complete, entry))
        }))
        .await?;
        let mut parts = Vec::with_capacity(outputs.len());
        let mut done_fragments = Vec::new();
        {
            let mut files = self.files.lock();
            for (key, elapsed, written_batches, was_complete, entry) in outputs {
                parts.push(entry);
                let evict = files
                    .get(&key)
                    .is_some_and(|cur| was_complete && cur.cells.len() == written_batches);
                if evict {
                    files.remove(&key);
                    let still_referenced = files
                        .keys()
                        .any(|(t, fr, _)| t == &key.0 && fr == &key.1);
                    if !still_referenced {
                        done_fragments.push((key.0, key.1));
                    }
                } else if let Some(cur) = files.get_mut(&key) {
                    if cur.cells.len() == written_batches {
                        cur.first_new_at = None;
                    }
                    cur.reader_waits = false;
                    cur.last_write = elapsed;
                    cur.written_at = Some(Instant::now());
                }
            }
        }
        if !done_fragments.is_empty() {
            let mut ends = self.ends.lock();
            for pair in done_fragments {
                ends.remove(&pair);
            }
        }
        Ok(parts)
    }

    /// Spec 5.10: complete, end, a waiting reader, or T = max(commit_interval, 10 × last write).
    fn is_due(f: &CellFile, now: Instant, end: bool, interval: Duration) -> bool {
        let Some(first) = f.first_new_at else {
            return false;
        };
        end || f.reader_waits
            || f.rows_total.is_some_and(|t| f.rows_done >= t)
            || now.saturating_duration_since(first) >= interval.max(f.last_write * 10)
    }

    /// Cells sorted by `_pos`, the last cell of a row wins; an `Id` fragment with rows not done
    /// returns `(sorted, true)` with `_pos` intact so the coordinator merges it against the live
    /// head dataset (safe across concurrent SplitMode::Rows leases and rebalances).
    async fn whole(
        &self,
        key: &(String, FragmentRef, String),
        f: &TakenCell,
    ) -> Result<(RecordBatch, bool)> {
        let sorted = match &f.order {
            CellOrder::InOrder => {
                let pieces = unify(&f.cells)?;
                arrow::compute::concat_batches(&pieces[0].schema(), &pieces)
                    .map_err(Error::storage)?
            }
            CellOrder::ByBatch(idx) => {
                let ordered: Vec<RecordBatch> = idx.iter().map(|&i| f.cells[i].clone()).collect();
                let pieces = unify(&ordered)?;
                arrow::compute::concat_batches(&pieces[0].schema(), &pieces)
                    .map_err(Error::storage)?
            }
            CellOrder::Dedup => {
                let pieces = unify(&f.cells)?;
                let all = arrow::compute::concat_batches(&pieces[0].schema(), &pieces)
                    .map_err(Error::storage)?;
                if strictly_increasing_bounds(&all).is_some() {
                    all
                } else {
                    let pos = pos_keys(&all);
                    let last: BTreeMap<&PosKey, u32> =
                        pos.iter().enumerate().map(|(i, p)| (p, i as u32)).collect();
                    take_rows(&all, &last.values().copied().collect::<Vec<_>>())?
                }
            }
        };
        let fields = op_fields(&sorted);
        let FragmentRef::Id(id) = key.1 else {
            if f.rows_total.is_some() && f.rows_total == Some(f.rows_done) {
                return Ok((file_columns(&sorted, &fields), false));
            }
            return Ok((sorted, true));
        };
        let physical = self
            .datasets
            .get(&key.0)
            .and_then(|d| d.get_fragment(id as usize))
            .and_then(|frag| frag.metadata().physical_rows)
            .map(|n| n as u64);
        if physical.is_some() && physical == Some(f.rows_done) {
            return Ok((file_columns(&sorted, &fields), false));
        }
        Ok((sorted, true))
    }

    async fn write(
        store: &Store,
        table: &str,
        out: &Schema,
        fragment: FragmentRef,
        op: &str,
        rows: RecordBatch,
    ) -> Result<(Part, Option<SchemaRef>)> {
        let (file, widened) =
            fg_store::tables::write::write_cells(store, table, out, fragment, op, rows).await?;
        Ok((op_part(table, file), widened))
    }
}

fn op_part(table: &str, file: FileRef) -> Part {
    let (deletes, depends_on) = Default::default();
    Part {
        table: table.to_string(),
        seq: 0,
        kind: PartKind::OpFiles,
        files: vec![file],
        inline: None,
        pack: None,
        deletes,
        ids: None,
        schema: None,
        schema_version: 0,
        depends_on,
        known: None,
    }
}

fn op_fields(b: &RecordBatch) -> Vec<String> {
    b.schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| !n.starts_with('_') && !is_internal(n))
        .collect()
}

/// Each op column with its key and recipe columns.
fn file_columns(b: &RecordBatch, fields: &[String]) -> RecordBatch {
    let names = fields
        .iter()
        .flat_map(|c| [c.clone(), internal_key_column(c), internal_recipe_column(c)]);
    let keep: Vec<usize> = names.filter_map(|n| b.schema().index_of(&n).ok()).collect();
    b.project(&keep).unwrap_or_else(|_| b.clone())
}

/// Returns `(first_pos, last_pos)` if every row in `b` has a non-null `_pos` strictly greater
/// than the preceding row, without per-row heap allocations.
fn strictly_increasing_bounds(b: &RecordBatch) -> Option<(PosKey, PosKey)> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let n = b.num_rows();
    if n == 0 {
        return None;
    }
    let list = b.column_by_name("_pos")?.as_list_opt::<i32>()?;
    if list.null_count() > 0 {
        return None;
    }
    let vals = list.values().as_primitive_opt::<Int64Type>()?;
    if vals.null_count() > 0 {
        return None;
    }
    let offsets = list.value_offsets();
    let raw = vals.values();
    let base = offsets[0] as usize;
    let end = offsets[n] as usize;
    if end == base + n && (0..n).all(|i| offsets[i + 1] - offsets[i] == 1) {
        let slice = &raw[base..end];
        if slice.windows(2).all(|w| w[0] < w[1]) {
            return Some((PosKey::Single(slice[0]), PosKey::Single(slice[n - 1])));
        }
        return None;
    }
    let first = &raw[offsets[0] as usize..offsets[1] as usize];
    let mut prev = first;
    for i in 1..n {
        let cur = &raw[offsets[i] as usize..offsets[i + 1] as usize];
        if cur <= prev {
            return None;
        }
        prev = cur;
    }
    Some((PosKey::from_slice(first), PosKey::from_slice(prev)))
}

fn overlaps(ranges: &BTreeMap<PosKey, (PosKey, usize)>, lo: &PosKey, hi: &PosKey) -> bool {
    if let Some((_, (prev_hi, _))) = ranges.range(..=lo).next_back()
        && prev_hi >= lo
    {
        return true;
    }
    if let Some((next_lo, _)) = ranges.range(lo..).next()
        && hi >= next_lo
    {
        return true;
    }
    false
}

fn extend_pos_keys(b: &RecordBatch, out: &mut HashSet<PosKey>) {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let Some(list) = b.column_by_name("_pos").and_then(|c| c.as_list_opt::<i32>()) else {
        for p in positions(b) {
            out.insert(PosKey::from_slice(&p));
        }
        return;
    };
    let Some(vals) = list.values().as_primitive_opt::<Int64Type>() else {
        for p in positions(b) {
            out.insert(PosKey::from_slice(&p));
        }
        return;
    };
    let offsets = list.value_offsets();
    let raw = vals.values();
    for i in 0..b.num_rows() {
        let cur = &raw[offsets[i] as usize..offsets[i + 1] as usize];
        out.insert(PosKey::from_slice(cur));
    }
}

fn pos_keys(b: &RecordBatch) -> Vec<PosKey> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let Some(list) = b.column_by_name("_pos").and_then(|c| c.as_list_opt::<i32>()) else {
        return positions(b)
            .into_iter()
            .map(|p| PosKey::from_slice(&p))
            .collect();
    };
    let Some(vals) = list.values().as_primitive_opt::<Int64Type>() else {
        return positions(b)
            .into_iter()
            .map(|p| PosKey::from_slice(&p))
            .collect();
    };
    let offsets = list.value_offsets();
    let raw = vals.values();
    (0..b.num_rows())
        .map(|i| PosKey::from_slice(&raw[offsets[i] as usize..offsets[i + 1] as usize]))
        .collect()
}

/// Rows whose cell failed: a value with no key (no cache entry, FRI 26).
fn failed_rows(b: &RecordBatch) -> u64 {
    let keys: Vec<ArrayRef> = op_fields(b)
        .iter()
        .filter_map(|c| b.column_by_name(&internal_key_column(c)).cloned())
        .collect();
    if keys.is_empty() || keys.iter().all(|k| k.null_count() == 0) {
        return 0;
    }
    if keys.len() == 1 {
        return keys[0].null_count() as u64;
    }
    (0..b.num_rows())
        .filter(|&i| keys.iter().any(|k| k.is_null(i)))
        .count() as u64
}

async fn physical_pos(ds: &lance::Dataset, id: u64) -> Result<Vec<Vec<i64>>> {
    let err = |e: lance::Error| Error::Storage(e.to_string());
    let f = ds
        .get_fragment(id as usize)
        .ok_or_else(|| Error::Storage(format!("no fragment {id}")))?;
    let rows = f.physical_rows().await.map_err(err)? as u64;
    let proj = ds.schema().project(&["_pos"]).map_err(err)?;
    let parts: Vec<RecordBatch> = f
        .read_physical_slice(0..rows, &proj, 8192)
        .await
        .map_err(err)?
        .buffered(1)
        .try_collect()
        .await
        .map_err(err)?;
    Ok(parts.iter().flat_map(positions).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(
        first: Option<Instant>,
        done: u64,
        total: Option<u64>,
        last_write: Duration,
    ) -> CellFile {
        CellFile {
            rows_done: done,
            rows_total: total,
            first_new_at: first,
            last_write,
            ..Default::default()
        }
    }

    #[test]
    fn an_op_file_is_due_when_complete_at_the_end_or_after_t() {
        let now = Instant::now();
        let s = Duration::from_secs(1);
        assert!(!CellWriters::is_due(
            &file(None, 5, Some(5), s),
            now,
            true,
            s
        ));
        assert!(CellWriters::is_due(
            &file(Some(now), 5, Some(5), s),
            now,
            false,
            s
        ));
        assert!(CellWriters::is_due(
            &file(Some(now), 1, Some(5), s),
            now,
            true,
            s
        ));
        assert!(!CellWriters::is_due(
            &file(Some(now), 1, Some(5), s),
            now,
            false,
            s
        ));
        let old = now - Duration::from_secs(2);
        assert!(CellWriters::is_due(
            &file(Some(old), 1, None, Duration::ZERO),
            now,
            false,
            s
        ));
        // T = 10 × the last write when that is longer.
        assert!(!CellWriters::is_due(
            &file(Some(old), 1, None, s),
            now,
            false,
            s
        ));
        let mut w = file(Some(now), 1, None, s);
        w.reader_waits = true;
        assert!(CellWriters::is_due(&w, now, false, s));
    }
}
