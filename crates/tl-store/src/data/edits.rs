//! Copy only affected blocks. Ordinals in a mask are relative to the old
//! live block. Permanent IDs survive compaction of holes after a deletion.
use super::{Block, Table, codec, table};
use crate::{Head, Store, db::Transaction, history::groups::Groups, pages};
use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_select::{
    concat::concat,
    take::{take, take_record_batch},
};
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::TargetPort;

use tl_storage::ObjectStore;
#[cfg(test)]
mod merge_tests;
mod stage;
pub use stage::StagedEdit;

fn pick(a: &ArrayRef, positions: &[u64]) -> Result<ArrayRef> {
    take(a, &UInt64Array::from(positions.to_vec()), None).map_err(|e| Error::Schema(e.to_string()))
}
pub(super) fn ids(tx: &dyn Transaction, b: &Block) -> Result<Vec<u64>> {
    match &b.ids {
        Some(page) => pages::load(tx, page),
        None => Ok((b.start..b.start + b.rows).collect()),
    }
}

#[derive(Default)]
pub(super) struct ChangedPage {
    pub rows: Vec<u64>,
    pub fields: Map<usize, Vec<u64>>,
}

#[derive(Default)]
struct Affected {
    rows: Map<u64, Vec<u64>>,
    columns: Map<usize, Map<u64, Vec<u64>>>,
    groups: Groups,
    seen: pages::Tree,
    prior: Vec<String>,
}
impl<S: ObjectStore> Store<S> {
    pub fn row_ids(&self, root: &str, block: u64) -> Result<Vec<u64>> {
        self.read(|tx, _| ids(tx, &table(tx, root)?.block(tx, block)?))
    }
    /// The writer validates every emitted frame against the granted output
    /// schema before concatenation. Positions refer to the prior live block.
    pub(super) async fn merge_output(
        &self,
        t: &mut Table,
        block: u64,
        positions: &[u64],
        batch: &RecordBatch,
    ) -> Result<ChangedPage> {
        if batch.num_columns() != t.schema.len() || t.schema.is_empty() || batch.num_rows() != positions.len()
        {
            return Err(invalid("wrong selected output shape"));
        }
        let columns = batch.columns().iter().cloned().enumerate().collect();
        // The extra per-field position buffers are disposable. Limit them
        // to one metadata record independently of the payload width.
        let width = batch.num_columns();
        let size = width.saturating_mul(positions.len()).saturating_mul(size_of::<u64>());
        let mut detail = (width > 1 && size <= pages::MAX_RECORD).then(Affected::default);
        let rows = self.patch(t, block, positions, columns, detail.as_mut()).await?;
        let mut fields = Map::new();
        if let Some(detail) = detail {
            for (field, mut blocks) in detail.columns {
                fields.insert(field, blocks.remove(&block).ok_or(Error::PlanStale)?);
            }
        }
        Ok(ChangedPage { rows, fields })
    }

    async fn replace(
        &self,
        t: &mut Table,
        block: u64,
        column: usize,
        positions: &[u64],
        values: &ArrayRef,
        affected: Option<&mut Affected>,
    ) -> Result<()> {
        let field = t.schema.get(column).ok_or_else(|| invalid("unknown edit column"))?;
        if field.key || positions.len() != values.len() {
            return Err(invalid("invalid sparse replacement"));
        }
        codec::validate_values(&field.ty, values)?;
        let columns = Map::from([(column, values.clone())]);
        let mut affected = affected;
        let changed = self.patch(t, block, positions, columns, affected.as_deref_mut()).await?;
        if let Some(record) = affected.filter(|_| !changed.is_empty()) {
            record.rows.insert(block, changed);
        }
        Ok(())
    }

    // Each caller supplies columns from a validated batch or a checked
    // replacement. Grouping data only exists for registered source edits.
    async fn patch(
        &self,
        t: &mut Table,
        i: u64,
        positions: &[u64],
        updates: Map<usize, ArrayRef>,
        mut affected: Option<&mut Affected>,
    ) -> Result<Vec<u64>> {
        let mut b = self.read(|tx, _| t.block(tx, i))?;
        if positions.windows(2).any(|p| p[0] >= p[1]) || positions.last().is_none_or(|&p| p >= b.rows) {
            return Err(invalid("invalid sparse replacement"));
        }
        let mut projection: Set<_> = updates.keys().copied().collect();
        if let Some(record) = &affected {
            projection.extend(record.groups.columns());
        }
        let wanted = projection.into_iter().collect::<Vec<_>>();
        let mut arrays: Map<_, _> = wanted.iter().copied().zip(self.arrays(&b, &wanted).await?).collect();
        let mut changed = vec![false; positions.len()];
        let mut replacements = Map::new();
        let mut indices: Vec<_> = (0..b.rows).collect();
        for (n, &pos) in positions.iter().enumerate() {
            indices[pos as usize] = b.rows + n as u64;
        }
        let mut separate = (affected.is_some() && updates.len() > 1).then(|| vec![false; positions.len()]);
        for (column, values) in updates {
            let old = &arrays[&column];
            let marks = match &mut separate {
                Some(mask) => {
                    mask.fill(false);
                    mask
                }
                None => &mut changed,
            };
            if !codec::mark_changes(old, &values, positions, marks) {
                continue;
            }
            if t.schema[column].key {
                return Err(invalid("selected output changed a key"));
            }
            if let Some(affected) = &mut affected {
                affected.groups.capture(i, column, positions, marks, |old_row, new_row| {
                    let before = codec::column(&old.slice(old_row, 1))?;
                    let after = codec::column(&values.slice(new_row, 1))?;
                    Ok((before.0, after.0))
                })?;
                if let Some(marks) = &separate {
                    let mut rows = Vec::new();
                    for (n, &pos) in positions.iter().enumerate() {
                        if marks[n] {
                            changed[n] = true;
                            rows.push(pos);
                        }
                    }
                    let marks = affected.columns.entry(column).or_default().entry(i).or_default();
                    marks.extend(rows);
                    marks.sort_unstable();
                }
            }
            let combined =
                concat(&[old.as_ref(), values.as_ref()]).map_err(|e| Error::Schema(e.to_string()))?;
            replacements.insert(column, pick(&combined, &indices)?);
        }
        if replacements.is_empty() {
            return Ok(Vec::new());
        }
        let changed: Vec<_> = positions.iter().zip(changed).filter_map(|(&p, c)| c.then_some(p)).collect();
        if let Some(affected) = affected {
            // Compare both ends of this edit as one operation. Joining an old
            // key component to a new one would invalidate a nonexistent bucket.
            let mut track = |arrays: &Map<usize, ArrayRef>| -> Result<()> {
                affected.groups.track(i, &changed, &affected.columns, |columns| {
                    let cols =
                        columns.iter().map(|c| pick(&arrays[c], &changed)).collect::<Result<Vec<_>>>()?;
                    codec::keys(&cols)
                })
            };
            track(&arrays)?;
            arrays.extend(replacements.clone());
            track(&arrays)?;
        }
        drop(arrays);
        let (columns, values): (Vec<_>, Vec<_>) = replacements.into_iter().unzip();
        let ids = self.persist_columns(&values).await?;
        for (column, id) in columns.into_iter().zip(ids) {
            b.columns[column] = id;
        }
        self.write(|tx, _| t.set_block(tx, i, &b))?;
        Ok(changed)
    }
    pub async fn replace_column(
        &self,
        root: &TableRoot,
        block: u64,
        column: usize,
        positions: &[u64],
        values: &ArrayRef,
    ) -> Result<TableRoot> {
        let mut t = self.read(|tx, _| table(tx, &root.content))?;
        if t.root != *root {
            return Err(Error::PlanStale);
        }
        self.replace(&mut t, block, column, positions, values, None).await?;
        self.write(|tx, _| t.save(tx, Some(root)))
    }
    async fn keyed(
        &self,
        t: &mut Table,
        data: RecordBatch,
        delete: bool,
        affected: &mut Affected,
    ) -> Result<()> {
        let primary = t.schema.iter().enumerate().filter(|(_, f)| f.key).map(|(i, _)| i).collect::<Vec<_>>();
        if primary.is_empty() {
            return Err(invalid("edit requires primary key"));
        }
        let keys = if delete {
            let fields = primary.iter().map(|&i| t.schema[i].clone()).collect();
            codec::validate(&fields, &data)?;
            codec::keys(data.columns())?
        } else {
            codec::validate(&t.schema, &data)?;
            t.keys(&data)?
        };
        if keys.iter().collect::<Set<_>>().len() != keys.len() {
            return Err(invalid("duplicate edit key"));
        }
        // The common one-batch case needs no scratch index. For a longer
        // stream, retain only the last batch and a paged set of earlier keys.
        if !affected.prior.is_empty() {
            self.write(|tx, _| {
                let prior = std::mem::take(&mut affected.prior);
                affected.seen.update(tx, prior.into_iter().map(|k| (k, "1".into())).collect())?;
                for chunk in keys.chunks(pages::LOOKUP_BATCH) {
                    if affected.seen.get_many(tx, chunk)?.iter().any(Option::is_some) {
                        return Err(invalid("duplicate edit key"));
                    }
                }
                Ok(())
            })?;
        }
        let mut grouped = Map::<u64, Map<u64, u64>>::new();
        let mut new = Vec::new();
        self.read(|tx, _| {
            for (batch, chunk) in keys.chunks(pages::LOOKUP_BATCH).enumerate() {
                let found = t.keys.get_many(tx, chunk)?;
                for (offset, value) in found.into_iter().enumerate() {
                    let row = (batch * pages::LOOKUP_BATCH + offset) as u64;
                    let value = value.unwrap_or_default();
                    if value.is_empty() {
                        if !delete {
                            new.push(row);
                        }
                        continue;
                    }
                    let (b, p) = value.split_once(':').ok_or(Error::PlanStale)?;
                    grouped
                        .entry(b.parse().map_err(|_| Error::PlanStale)?)
                        .or_default()
                        .insert(p.parse().map_err(|_| Error::PlanStale)?, row);
                }
            }
            Ok(())
        })?;
        affected.prior = keys;
        for (i, updates) in grouped {
            if delete {
                self.delete_rows(t, i, updates.keys().copied().collect(), &primary).await?;
                continue;
            }
            let positions = updates.keys().copied().collect::<Vec<_>>();
            let source = updates.values().copied().collect::<Vec<_>>();
            let mut columns = Map::new();
            for (column, values) in data.columns().iter().enumerate() {
                if !t.schema[column].key {
                    columns.insert(column, pick(values, &source)?);
                }
            }
            if !columns.is_empty() {
                let changed = self.patch(t, i, &positions, columns, Some(affected)).await?;
                if !changed.is_empty() {
                    let rows = affected.rows.entry(i).or_default();
                    rows.extend(changed);
                    rows.sort_unstable();
                }
            }
        }
        if !new.is_empty() {
            let batch = take_record_batch(&data, &UInt64Array::from(new))
                .map_err(|e| Error::Schema(e.to_string()))?;
            self.append_blocks(t, &batch).await?;
        }
        Ok(())
    }
    async fn delete_rows(&self, t: &mut Table, i: u64, removed: Set<u64>, primary: &[usize]) -> Result<()> {
        let mut b = self.read(|tx, _| t.block(tx, i))?;
        let old = self.arrays(&b, &(0..b.columns.len()).collect::<Vec<_>>()).await?;
        let keys = codec::keys(&primary.iter().map(|&c| old[c].clone()).collect::<Vec<_>>())?;
        let keep = (0..b.rows).filter(|p| !removed.contains(p)).collect::<Vec<_>>();
        let values = old.iter().map(|col| pick(col, &keep)).collect::<Result<Vec<_>>>()?;
        b.columns = if keep.is_empty() {
            vec![tl_run::ArtifactId::default(); values.len()]
        } else {
            self.persist_columns(&values).await?
        };
        self.write(|tx, _| {
            let previous = ids(tx, &b)?;
            let mut mapping = keys.iter().cloned().map(|k| (k, String::new())).collect::<Map<_, _>>();
            for (pos, &row) in keep.iter().enumerate() {
                mapping.insert(keys[row as usize].clone(), format!("{i}:{pos}"));
            }
            t.keys.update(tx, mapping)?;
            let live = keep.iter().map(|&p| previous[p as usize]).collect::<Vec<_>>();
            b.set_ids(tx, &live)?;
            t.count_inline(&old, b.rows - live.len() as u64, true)?;
            t.root.rows -= b.rows - live.len() as u64;
            b.rows = live.len() as u64;
            t.set_block(tx, i, &b)
        })
    }
}
