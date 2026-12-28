//! Trusted workers compare logical cells while they hold both batches.
//! No raw cells cross the coordinator.
use super::EditInput;
use arrow_array::{ArrayRef, RecordBatch};
use serde::{Deserialize, Serialize};
use tl_columns::take_rows;
use tl_core::{Hash, Map, Result, Set};
use tl_graph::Schema;

/// Most changed cells one incremental group patch may describe.
pub const PATCH_BUDGET: usize = 65_536;

pub(crate) type Cells = Map<usize, Vec<(Hash, Hash)>>;
pub type Membership = Vec<(Vec<usize>, Vec<Hash>)>;

#[derive(Serialize, Deserialize)]
pub struct EditChanges {
    pub retired: Vec<Hash>,
    pub inline: Vec<usize>,
    pub fields: Map<usize, Vec<u64>>,
    pub cells: Option<Cells>,
    pub before: Membership,
    pub after: Membership,
}

/// Rows of the previous block that no retained position names.
pub fn removed_rows(rows: u64, retained: &[u64]) -> Vec<u64> {
    (0..rows).filter(|p| retained.binary_search(p).is_err()).collect()
}

pub fn changed_rows(fields: &Map<usize, Vec<u64>>) -> Vec<u64> {
    fields.values().flatten().copied().collect::<Set<_>>().into_iter().collect()
}

pub(crate) fn changed_fields(
    schema: &Schema,
    old: &[ArrayRef],
    batch: &RecordBatch,
    indices: &[u64],
) -> Result<Map<usize, Vec<u64>>> {
    let replaced = indices
        .iter()
        .enumerate()
        .filter_map(|(i, &v)| (i as u64 != v).then_some(i as u64))
        .collect::<Vec<_>>();
    let mut fields = Map::new();
    for (i, column) in old.iter().enumerate() {
        if schema[i].key {
            continue;
        }
        let mut marks = vec![false; replaced.len()];
        if tl_columns::mark_changes(column, &take_rows(batch.column(i), &replaced)?, &replaced, &mut marks) {
            let changed = replaced.iter().zip(marks).filter_map(|(&p, c)| c.then_some(p)).collect();
            fields.insert(i, changed);
        }
    }
    Ok(fields)
}

impl EditInput {
    pub(crate) fn compare(
        &self,
        old: &[ArrayRef],
        batch: &RecordBatch,
        indices: &[u64],
        inline: Vec<usize>,
    ) -> Result<EditChanges> {
        let mut fields = Map::new();
        let tracked: Set<usize> = self.patch_fields.iter().copied().collect();
        let mut cells = (!self.groupings.is_empty() && !tracked.is_empty()).then(Map::new);
        let mut budget = PATCH_BUDGET;
        let rows = if old.is_empty() {
            (0..batch.num_rows() as u64).collect()
        } else if self.delete {
            removed_rows(old[0].len() as u64, indices)
        } else {
            fields = changed_fields(&self.schema, old, batch, indices)?;
            for (&i, changed) in &fields {
                if !tracked.contains(&i) {
                    continue;
                }
                let column = &old[i];
                let after = batch.column(i);
                if changed.len() > budget {
                    cells = None;
                }
                if let Some(cells) = cells.as_mut() {
                    let mut pairs = Vec::new();
                    for &p in changed {
                        let hash = |a: &ArrayRef| tl_columns::column_id(&a.slice(p as usize, 1)).map(|h| h.0);
                        pairs.push((hash(column)?, hash(after)?));
                    }
                    cells.insert(i, pairs);
                    budget -= changed.len();
                }
            }
            changed_rows(&fields)
        };
        let keys = |arrays: &[ArrayRef]| -> Result<Membership> {
            if rows.is_empty() || arrays.is_empty() {
                return Ok(Vec::new());
            }
            self.groupings
                .iter()
                .map(|g| {
                    let key = g.iter().map(|&i| take_rows(&arrays[i], &rows)).collect::<Result<Vec<_>>>()?;
                    Ok((g.clone(), tl_columns::hash_rows(&key)?))
                })
                .collect()
        };
        let retired = if self.by_id && self.delete {
            let primary = self
                .schema
                .iter()
                .enumerate()
                .filter(|(_, f)| f.key)
                .map(|(i, _)| take_rows(&old[i], &rows))
                .collect::<Result<Vec<_>>>()?;
            tl_columns::hash_rows(&primary)?
        } else {
            Vec::new()
        };
        Ok(EditChanges {
            retired,
            inline,
            fields,
            cells,
            before: keys(old)?,
            after: if self.delete { Vec::new() } else { keys(batch.columns())? },
        })
    }
}
