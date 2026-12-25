//! Block-level patches of a table: the positions a change affects and the
//! copied blocks that replace them.
pub(crate) mod dependency;
pub(crate) mod groups;
pub(crate) mod import;
mod lookup;
use crate::{changes::groups::Groups, table::Table, tables::Tables};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_select::concat::concat;
use tl_catalog::TableRoot;
use tl_columns::{rebind_type, take_rows};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_storage::ObjectStore;

#[derive(Default)]
pub struct ChangedPage {
    pub rows: Vec<u64>,
    pub fields: Map<usize, Vec<u64>>,
}

#[derive(Default)]
pub struct Affected {
    pub rows: Map<u64, Vec<u64>>,
    pub columns: Map<usize, Map<u64, Vec<u64>>>,
    pub groups: Groups,
    pub seen: tl_owner::Tree,
    pub prior: Vec<String>,
}

impl Affected {
    pub fn deleted(&mut self, i: u64, rows: u64, removed: &Set<u64>) {
        // Multiple deletion frames can compact this block repeatedly.
        // Keep each mask relative to its original committed positions.
        let prior = self.rows.entry(i).or_default();
        let newly = (0..rows + prior.len() as u64)
            .filter(|pos| prior.binary_search(pos).is_err())
            .enumerate()
            .filter_map(|(pos, old)| removed.contains(&(pos as u64)).then_some(old))
            .collect::<Vec<_>>();
        prior.extend(newly);
        prior.sort_unstable();
    }

    pub fn inserted(&mut self, batch: &RecordBatch) -> Result<()> {
        for offset in (0..batch.num_rows()).step_by(crate::table::BLOCK_ROWS) {
            let frame = batch.slice(offset, crate::table::BLOCK_ROWS.min(batch.num_rows() - offset));
            self.groups.membership(|cols| {
                tl_columns::hash_rows(&cols.iter().map(|&i| frame.column(i).clone()).collect::<Vec<_>>())
            })?;
        }
        Ok(())
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    /// The writer validates every emitted frame against the granted output
    /// schema before concatenation. Positions refer to the prior live block.
    pub(crate) async fn merge_output(
        self,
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
        // The extra per-field position buffers are disposable. Bound them
        // by actual changed entries rather than disabling tracking for wide tables.
        let width = batch.num_columns();
        let mut detail = (width > 1).then(Affected::default);
        let rows = self.patch(t, block, positions, columns, detail.as_mut()).await?;
        let mut fields = Map::new();
        if let Some(detail) = detail {
            let mut budget = tl_owner::MAX_RECORD;
            for (field, mut blocks) in detail.columns {
                let positions = blocks.remove(&block).ok_or(Error::PlanStale)?;
                let cost = positions.len().saturating_mul(size_of::<u64>());
                if cost > budget {
                    fields.clear();
                    break;
                }
                budget -= cost;
                fields.insert(field, positions);
            }
        }
        Ok(ChangedPage { rows, fields })
    }

    // Each caller supplies columns from a validated batch or a checked
    // replacement. Grouping data only exists for registered source edits.
    pub async fn patch(
        self,
        t: &mut Table,
        i: u64,
        positions: &[u64],
        updates: Map<usize, ArrayRef>,
        mut affected: Option<&mut Affected>,
    ) -> Result<Vec<u64>> {
        let mut b = self.owner.read(|tx, _| t.block(tx, i))?;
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
            let ty = &t.schema[column].ty;
            let original = &arrays[&column];
            let (prior, values) = if ty.holds_descriptors()
                && tl_columns::mixes_blobs(ty, [original.data_type(), values.data_type()])
            {
                (
                    tl_pack::promote_blobs(self.owner, ty, original, false).await?,
                    tl_pack::promote_blobs(self.owner, ty, &values, false).await?,
                )
            } else {
                (original.clone(), values)
            };
            let old = &rebind_type(&prior, values.data_type())?;
            let marks = match &mut separate {
                Some(mask) => {
                    mask.fill(false);
                    mask
                }
                None => &mut changed,
            };
            if !tl_columns::mark_changes(old, &values, positions, marks) {
                continue;
            }
            if t.schema[column].key {
                return Err(invalid("selected output changed a key"));
            }
            if original.data_type() != values.data_type() {
                t.count_column(column, original, b.rows, true)?;
                t.count_column(column, &values, b.rows, false)?;
            }
            if let Some(affected) = &mut affected {
                affected.groups.capture(i, column, positions, marks, |old_row, new_row| {
                    let before = tl_columns::column_id(&old.slice(old_row, 1))?;
                    let after = tl_columns::column_id(&values.slice(new_row, 1))?;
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
            replacements.insert(column, take_rows(&combined, &indices)?);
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
                    let cols = columns
                        .iter()
                        .map(|c| take_rows(&arrays[c], &changed))
                        .collect::<Result<Vec<_>>>()?;
                    tl_columns::hash_rows(&cols)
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
            b.slices.remove(&column);
        }
        self.owner.write(|tx, _| t.set_block(tx, i, &b))?;
        Ok(changed)
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub async fn delete_rows(
        self,
        t: &mut Table,
        i: u64,
        removed: Set<u64>,
        primary: &[usize],
        affected: &mut Affected,
    ) -> Result<()> {
        let mut b = self.owner.read(|tx, _| t.block(tx, i))?;
        let old = self.arrays(&b, &(0..b.columns.len()).collect::<Vec<_>>()).await?;
        let keys = tl_columns::hash_rows(&primary.iter().map(|&c| old[c].clone()).collect::<Vec<_>>())?;
        if affected.groups.columns().next().is_some() {
            let positions = removed.iter().copied().collect::<Vec<_>>();
            affected.groups.membership(|cols| {
                tl_columns::hash_rows(
                    &cols.iter().map(|&i| take_rows(&old[i], &positions)).collect::<Result<Vec<_>>>()?,
                )
            })?;
            affected.deleted(i, b.rows, &removed);
        }
        let keep = (0..b.rows).filter(|p| !removed.contains(p)).collect::<Vec<_>>();
        let values = old.iter().map(|col| take_rows(col, &keep)).collect::<Result<Vec<_>>>()?;
        b.slices.clear();
        b.columns = if keep.is_empty() {
            vec![tl_run::ArtifactId::default(); values.len()]
        } else {
            self.persist_columns(&values).await?
        };
        self.owner.write(|tx, _| {
            let previous = b.row_ids(tx)?;
            let mut mapping = keys.iter().cloned().map(|k| (k, String::new())).collect::<Map<_, _>>();
            if !keys.is_empty() {
                for (pos, &row) in keep.iter().enumerate() {
                    mapping.insert(keys[row as usize].clone(), format!("{i}:{pos}"));
                }
                t.keys.update(tx, mapping)?;
            }
            let live = keep.iter().map(|&p| previous[p as usize]).collect::<Vec<_>>();
            b.set_ids(tx, &live)?;
            t.count_inline(&old, b.rows - live.len() as u64, true)?;
            t.root.rows -= b.rows - live.len() as u64;
            b.rows = live.len() as u64;
            t.set_block(tx, i, &b)
        })
    }
}

impl<S: ObjectStore> Tables<'_, S> {
    pub fn row_ids(self, root: &str, block: u64) -> Result<Vec<u64>> {
        self.owner.read(|tx, _| Table::open(tx, root)?.block(tx, block)?.row_ids(tx))
    }

    pub async fn replace(
        self,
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
        tl_columns::validate_values(&field.ty, values)?;
        let columns = Map::from([(column, values.clone())]);
        let mut affected = affected;
        let changed = self.patch(t, block, positions, columns, affected.as_deref_mut()).await?;
        if let Some(record) = affected.filter(|_| !changed.is_empty()) {
            record.rows.insert(block, changed);
        }
        Ok(())
    }

    /// One column edit in its own transaction, for the merge tests.
    #[cfg(test)]
    pub(crate) async fn replace_column(
        self,
        root: &TableRoot,
        block: u64,
        column: usize,
        positions: &[u64],
        values: &ArrayRef,
    ) -> Result<TableRoot> {
        let mut t = self.owner.read(|tx, _| Table::open(tx, &root.content))?;
        if t.root != *root {
            return Err(Error::PlanStale);
        }
        self.replace(&mut t, block, column, positions, values, None).await?;
        self.owner.write(|tx, _| t.save(tx, Some(root)))
    }
}

#[cfg(test)]
#[path = "tests/merge.rs"]
mod merge;
