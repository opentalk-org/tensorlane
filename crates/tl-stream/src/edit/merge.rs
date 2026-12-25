//! Merge replaced rows into one block's current columns.
use arrow_array::RecordBatch;
use arrow_select::interleave::interleave;
use serde::{Deserialize, Serialize};
use tl_columns::{rebind_type, take_rows};
use tl_core::{Error, Result};
use tl_graph::Schema;
use tl_pack::{ReadGrant, WorkerBlobs};

#[derive(Serialize, Deserialize)]
pub struct EditBlock {
    // Indices address the previous block, computed rows and optionally
    // the original block for undo, concatenated in that order.
    pub columns: Vec<ReadGrant>,
    pub original: Vec<ReadGrant>,
    pub indices: Vec<u64>,
}

impl EditBlock {
    pub(crate) async fn merge(
        &self,
        schema: &Schema,
        rows: Option<&RecordBatch>,
        blobs: Option<&mut WorkerBlobs<'_>>,
    ) -> Result<(Vec<usize>, RecordBatch)> {
        self.merge_inner(schema, rows, blobs, None).await
    }

    pub(crate) async fn merge_inner(
        &self,
        schema: &Schema,
        rows: Option<&RecordBatch>,
        mut blobs: Option<&mut WorkerBlobs<'_>>,
        mut previous: Option<&mut Vec<arrow_array::ArrayRef>>,
    ) -> Result<(Vec<usize>, RecordBatch)> {
        let mut inline = Vec::new();
        if self.columns.len() != schema.len()
            || rows.is_some_and(|r| r.num_columns() != schema.len())
            || !self.original.is_empty() && self.original.len() != schema.len()
        {
            return Err(Error::PlanStale);
        }
        let mut arrays = Vec::new();
        for (i, read) in self.columns.iter().enumerate() {
            let old = tl_columns::decode_column(read.download().await?).await?;
            let ty = &schema[i].ty;
            if tl_columns::has_inline_blobs(ty, old.data_type()) {
                inline.push(i);
            }
            if let Some(values) = previous.as_mut() {
                values.push(old.clone());
            }
            let mut parts = vec![old];
            if let Some(new) = rows {
                parts.push(new.column(i).clone());
            }
            if let Some(original) = self.original.get(i) {
                parts.push(tl_columns::decode_column(original.download().await?).await?);
            }
            arrays.push(merge_column(parts, &self.indices, ty, blobs.as_deref_mut()).await?);
        }
        let batch = RecordBatch::try_from_iter(schema.iter().map(|f| f.name.as_str()).zip(arrays))
            .map_err(tl_core::runtime)?;
        Ok((inline, batch))
    }
}

// Editing one cell can switch a whole block from inline bytes to blob
// descriptors. Convert only referenced values, including restored values
// from an original block with a different physical layout.
async fn merge_column(
    mut parts: Vec<arrow_array::ArrayRef>,
    indices: &[u64],
    ty: &tl_graph::TypeSpec,
    blobs: Option<&mut WorkerBlobs<'_>>,
) -> Result<arrow_array::ArrayRef> {
    let mut picks = Vec::with_capacity(indices.len());
    for &index in indices {
        let mut i = usize::try_from(index).map_err(tl_core::runtime)?;
        let part = parts
            .iter()
            .position(|a| {
                if i < a.len() {
                    return true;
                }
                i -= a.len();
                false
            })
            .ok_or(Error::PlanStale)?;
        picks.push((part, i));
    }
    if ty.holds_descriptors() && tl_columns::mixes_blobs(ty, parts.iter().map(|a| a.data_type())) {
        let sink = blobs.ok_or(Error::PlanStale)?;
        for (i, array) in parts.iter_mut().enumerate() {
            let mut positions = Vec::new();
            for (_, pos) in picks.iter_mut().filter(|(p, _)| *p == i) {
                positions.push(*pos as u64);
                *pos = positions.len() - 1;
            }
            *array = tl_pack::promote_blobs(&mut *sink, ty, &take_rows(array, &positions)?, false).await?;
        }
    }
    let (first, others) = parts.split_first_mut().ok_or(Error::PlanStale)?;
    for array in others {
        *array = rebind_type(array, first.data_type())?;
    }
    let arrays = parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
    interleave(&arrays, &picks).map_err(tl_core::runtime)
}
