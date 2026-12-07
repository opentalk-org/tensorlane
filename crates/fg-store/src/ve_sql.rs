//! DataFusion SQL execution over Value-Edge groups, sibling edges, masks, and deletion bitmaps.

use crate::objstore::Store;
use crate::ve_store::{read_edge, read_epack_edge, read_group, read_spilled_deletion};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{Field, Schema, SchemaRef};
use fg_model::edge::{ChildEndOffsets, DelBitmap, GroupStats};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use lance::deps::datafusion::datasource::MemTable;
use lance::deps::datafusion::prelude::SessionContext;
use std::collections::BTreeMap;
use std::sync::Arc;

/// One physical group's column sources + active deletion bitmap & optional WHERE mask.
#[derive(Clone, Debug)]
pub struct VeGroupBinding {
    pub group: Key,
    pub del_bitmap: DelBitmap,
    pub mask_bits: Option<Vec<bool>>,
    pub stats: BTreeMap<String, GroupStats>,
    pub edge_overrides: BTreeMap<String, EdgeSource>,
}

#[derive(Clone, Debug)]
pub enum EdgeSource {
    EdgeFile(Key),
    Epack { epack_ref: String, edge: Key },
}

/// A resolved `.tlane` view/table ready for projection-pushed SQL scanning.
#[derive(Clone, Debug)]
pub struct VeTableSpec {
    pub schema: SchemaRef,
    pub base_cols: Vec<String>,
    pub groups: Vec<VeGroupBinding>,
}

impl VeTableSpec {
    /// Fast RAM `COUNT(*)` using `popcount(mask & ~del_bitmap)` without reading data pages.
    pub fn fast_count(&self) -> Option<u64> {
        let mut total = 0u64;
        for g in &self.groups {
            if matches!(g.del_bitmap, DelBitmap::Spilled { .. }) {
                return None;
            }
            if let Some(mask) = &g.mask_bits {
                for (i, &keep) in mask.iter().enumerate() {
                    if keep && g.del_bitmap.contains_inline(i as u32) == Some(false) {
                        total += 1;
                    }
                }
            } else {
                let rows = g.stats.values().next()?.row_count;
                total += rows.saturating_sub(g.del_bitmap.count() as u64);
            }
        }
        Some(total)
    }

    /// Prunes groups using supergroup zone-map stats (`col > threshold`), then materializes only
    /// requested `projected_cols` (zipping base group + sibling edges by offset, skipping deleted rows).
    pub async fn scan_projected(
        &self,
        store: &Store,
        projected_cols: Option<&[String]>,
        f64_gt_prune: Option<(&str, f64)>,
    ) -> Result<Vec<RecordBatch>> {
        let want: Vec<String> = match projected_cols {
            Some(cols) => cols.to_vec(),
            None => self.schema.fields().iter().map(|f| f.name().clone()).collect(),
        };
        let mut out = Vec::new();
        for g in &self.groups {
            if let Some((col, thr)) = f64_gt_prune
                && let Some(st) = g.stats.get(col)
                && !st.may_match_f64_gt(thr)
            {
                continue; // Zone-map pruned! 0 GETs!
            }
            let need_base = want.iter().any(|c| self.base_cols.contains(c));
            let mut col_map: BTreeMap<String, (Field, ArrayRef)> = BTreeMap::new();
            let mut n_rows = None;

            if need_base {
                let batches = read_group(store, g.group).await?;
                if let Some(b) = batches.first() {
                    n_rows = Some(b.num_rows());
                    for (i, f) in b.schema().fields().iter().enumerate() {
                        if want.contains(f.name()) {
                            col_map.insert(f.name().clone(), (f.as_ref().clone(), b.column(i).clone()));
                        }
                    }
                }
            }

            for c in &want {
                if col_map.contains_key(c) {
                    continue;
                }
                let Some(src) = g.edge_overrides.get(c) else { continue };
                let batches = match src {
                    EdgeSource::EdgeFile(edge) => read_edge(store, *edge, g.group).await?,
                    EdgeSource::Epack { epack_ref, edge } => {
                        read_epack_edge(store, epack_ref, *edge, g.group).await?
                    }
                };
                if let Some(b) = batches.first() {
                    n_rows.get_or_insert(b.num_rows());
                    let idx = b.schema().index_of(c).unwrap_or(0);
                    col_map.insert(
                        c.clone(),
                        (Field::new(c, b.column(idx).data_type().clone(), true), b.column(idx).clone()),
                    );
                }
            }

            let Some(rows) = n_rows else { continue };
            let mut fields = Vec::with_capacity(want.len());
            let mut arrays = Vec::with_capacity(want.len());
            for c in &want {
                let (f, a) = col_map
                    .remove(c)
                    .ok_or_else(|| Error::NotFound(format!("column {c} in group {}", g.group)))?;
                fields.push(f);
                arrays.push(a);
            }
            let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
            let filtered =
                apply_mask_and_deletions(store, &batch, rows, g.mask_bits.as_deref(), &g.del_bitmap).await?;
            if filtered.num_rows() > 0 {
                out.push(filtered);
            }
        }
        Ok(out)
    }
}

async fn apply_mask_and_deletions(
    store: &Store,
    batch: &RecordBatch,
    rows: usize,
    mask: Option<&[bool]>,
    del: &DelBitmap,
) -> Result<RecordBatch> {
    if mask.is_none() && del.is_empty() {
        return Ok(batch.clone());
    }
    let spilled = match del {
        DelBitmap::Spilled { hash, .. } => Some(read_spilled_deletion(store, *hash).await?),
        _ => None,
    };
    let mut keep = Vec::with_capacity(rows);
    for i in 0..rows {
        let m = mask.is_none_or(|b| b.get(i).copied().unwrap_or(false));
        let d = match (&spilled, del) {
            (Some(v), _) => v.binary_search(&(i as u32)).is_ok(),
            (None, _) => del.contains_inline(i as u32).unwrap_or(false),
        };
        keep.push(m && !d);
    }
    let pred = BooleanArray::from(keep);
    lance::deps::datafusion::arrow::compute::filter_record_batch(batch, &pred).map_err(Error::from)
}

/// Runs a DataFusion SQL query over resolved Value-Edge tables.
pub async fn query_ve_sql(
    store: &Store,
    tables: &BTreeMap<String, VeTableSpec>,
    sql: &str,
) -> Result<Vec<RecordBatch>> {
    let ctx = SessionContext::new();
    for (name, spec) in tables {
        let batches = spec.scan_projected(store, None, None).await?;
        let schema = batches.first().map(|b| b.schema()).unwrap_or_else(|| spec.schema.clone());
        let mem = MemTable::try_new(schema, vec![batches]).map_err(|e| Error::Failed(e.to_string()))?;
        ctx.register_table(name.as_str(), Arc::new(mem)).map_err(|e| Error::Failed(e.to_string()))?;
    }
    let df = ctx.sql(sql).await.map_err(|e| Error::Invalid(e.to_string()))?;
    df.collect().await.map_err(|e| Error::Failed(e.to_string()))
}

/// Propagates deleted parent offsets in `G` to child offsets in `O(deleted_parents)` with 0 reads of `G`.
pub fn propagate_parent_deletions(offsets: &ChildEndOffsets, deleted_parents: &[u32]) -> Vec<u32> {
    let mut child_dels = Vec::new();
    for &p in deleted_parents {
        if let Some((start, end)) = offsets.slice(p as usize) {
            child_dels.extend((start..end).map(|c| c as u32));
        }
    }
    child_dels.sort_unstable();
    child_dels.dedup();
    child_dels
}

/// Composed `WHERE` mask evaluated ONLY on `parent_mask`-true rows (short-circuit safe!).
#[derive(Clone, Debug, PartialEq)]
pub struct ComposedMask {
    pub bits: Vec<bool>,
    pub live_count: usize,
    pub selectivity: f64,
    pub needs_dense_compaction: bool,
}

impl ComposedMask {
    pub fn evaluate<F>(parent_mask: Option<&[bool]>, total_rows: usize, mut pred: F) -> Self
    where
        F: FnMut(usize) -> bool,
    {
        let mut bits = vec![false; total_rows];
        let mut live_count = 0usize;
        for (i, slot) in bits.iter_mut().enumerate() {
            if parent_mask.is_none_or(|pm| pm.get(i).copied().unwrap_or(false)) && pred(i) {
                *slot = true;
                live_count += 1;
            }
        }
        let selectivity = if total_rows == 0 { 1.0 } else { live_count as f64 / total_rows as f64 };
        Self { bits, live_count, selectivity, needs_dense_compaction: selectivity < 0.05 && total_rows > 0 }
    }

    pub fn filter_dense(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let pred = BooleanArray::from(self.bits.clone());
        lance::deps::datafusion::arrow::compute::filter_record_batch(batch, &pred).map_err(Error::from)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AggUpdate {
    Updated,
    NeedsRecompute,
}

/// 2-stage partial aggregate state for `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` with `-1` Z-set support.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PartialAgg {
    pub count: u64,
    pub sum: f64,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub non_finite_count: u64,
}

impl PartialAgg {
    pub fn apply_insert(&mut self, v: f64) {
        self.count += 1;
        if !v.is_finite() {
            self.non_finite_count += 1;
            return;
        }
        self.sum += v;
        self.min = Some(self.min.map_or(v, |m| m.min(v)));
        self.max = Some(self.max.map_or(v, |m| m.max(v)));
    }

    pub fn apply_delete(&mut self, v: f64) -> AggUpdate {
        if self.count == 0 {
            return AggUpdate::NeedsRecompute;
        }
        self.count -= 1;
        if !v.is_finite() {
            self.non_finite_count = self.non_finite_count.saturating_sub(1);
            return AggUpdate::NeedsRecompute;
        }
        if self.min == Some(v) || self.max == Some(v) {
            return AggUpdate::NeedsRecompute;
        }
        self.sum -= v;
        if self.count == 0 {
            self.min = None;
            self.max = None;
            self.sum = 0.0;
        }
        AggUpdate::Updated
    }

    pub fn avg(&self) -> Option<f64> {
        let finite = self.count.saturating_sub(self.non_finite_count);
        (finite > 0).then_some(self.sum / finite as f64)
    }

    pub fn merge(parts: &[PartialAgg]) -> PartialAgg {
        let mut out = PartialAgg::default();
        for p in parts {
            out.count += p.count;
            out.sum += p.sum;
            out.non_finite_count += p.non_finite_count;
            if let Some(m) = p.min {
                out.min = Some(out.min.map_or(m, |cur| cur.min(m)));
            }
            if let Some(m) = p.max {
                out.max = Some(out.max.map_or(m, |cur| cur.max(m)));
            }
        }
        out
    }
}

/// Tier-3 2-stage local pre-dedup for `DISTINCT` / `COUNT DISTINCT` (shrinks shuffle 10-1,000x).
pub fn local_pre_dedup<'a>(vals: impl IntoIterator<Item = &'a str>) -> std::collections::BTreeSet<String> {
    vals.into_iter().map(str::to_owned).collect()
}

pub fn merge_distinct(parts: &[std::collections::BTreeSet<String>]) -> std::collections::BTreeSet<String> {
    parts.iter().flat_map(|s| s.iter().cloned()).collect()
}

/// Tier-2 `LEFT JOIN` right-edit pruning: skips every left group whose key set does not intersect
/// `changed_right_keys` (newly inserted OR newly deleted right keys).
pub fn left_join_affected_groups(
    left_groups: &[(Key, std::collections::BTreeSet<Key>)],
    changed_right_keys: &std::collections::BTreeSet<Key>,
) -> Vec<Key> {
    left_groups.iter().filter(|(_, keys)| !keys.is_disjoint(changed_right_keys)).map(|(g, _)| *g).collect()
}

#[cfg(test)]
#[path = "tests/ve_sql.rs"]
mod tests;
