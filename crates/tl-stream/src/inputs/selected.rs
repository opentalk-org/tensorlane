//! Selected parents of an incremental assignment. The worker merges new
//! rows into signed prior blocks and copies retained ranges between them.
use super::{RemoteInputs, SlotKey};
use crate::edit::EditBlock;
use arrow_array::RecordBatch;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use serde::{Deserialize, Serialize};
use std::{ops::Range, sync::Arc};
use tl_columns::{filter_ordinals, surviving_positions, take_joined};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::Schema;
use tl_pack::{ReadGrant, WorkerBlobs};

#[derive(Default, Serialize, Deserialize)]
pub struct SelectedInput {
    pub slots: Set<SlotKey>,
    pub rows: Vec<Vec<u64>>,
    pub filtered: Option<FilteredInput>,
    pub merge: Map<String, Vec<EditBlock>>,
    pub copies: Map<String, RetainedCopies>,
}

/// Retained output ranges by the parent they precede.
#[derive(Clone, Serialize, Deserialize, Default)]
pub struct RetainedCopies {
    pub steps: Vec<(u64, u64, Range<usize>, usize)>,
    pub reads: Map<u64, Vec<ReadGrant>>,
}

/// Surviving positions and the prior output pages they merge into.
#[derive(Serialize, Deserialize)]
pub struct FilteredInput {
    pub selected: Vec<u64>,
    pub pages: Vec<(Vec<u64>, Vec<ReadGrant>)>,
}

impl FilteredInput {
    async fn project(
        &self,
        schema: &Schema,
        mut batches: BoxStream<'_, Result<RecordBatch>>,
    ) -> Result<Option<RecordBatch>> {
        let mut parts = Vec::new();
        let mut budget = 64usize << 20;
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            filter_ordinals(&batch, schema.len())?;
            budget = budget
                .checked_sub(batch.get_array_memory_size())
                .ok_or_else(|| invalid("filter output exceeds 64 MiB"))?;
            rows += batch.num_rows();
            if rows > self.selected.len() {
                return Err(Error::PlanStale);
            }
            parts.push(batch);
        }
        if parts.is_empty() {
            return Ok(None);
        }
        take_joined(&mut parts).map(Some)
    }

    pub(crate) fn rewrite<'a>(
        &'a self,
        schema: &'a Schema,
        batches: BoxStream<'a, Result<RecordBatch>>,
        blobs: WorkerBlobs<'a>,
    ) -> BoxStream<'a, Result<RecordBatch>> {
        let init = async move {
            let mut rows = self.project(schema, batches).await?;
            let live = if let Some(batch) = rows.as_mut() {
                let live =
                    surviving_positions(&self.selected, filter_ordinals(batch, schema.len())?.values())?;
                batch.remove_column(schema.len());
                live
            } else {
                Vec::new()
            };
            let state = (0, 0, live, rows, blobs);
            Ok::<_, Error>(stream::try_unfold(state, move |(page, from, live, rows, mut blobs)| async move {
                if page >= self.pages.len().max(1) || self.pages.is_empty() && rows.is_none() {
                    return Ok(None);
                }
                let (members, columns) = self.pages.get(page).cloned().unwrap_or_default();
                let end = if page + 1 < self.pages.len() {
                    let last = members.last().ok_or(Error::PlanStale)?;
                    live.partition_point(|id| id <= last)
                } else {
                    live.len()
                };
                let mut order = members
                    .iter()
                    .copied()
                    .enumerate()
                    .filter(|(_, id)| self.selected.binary_search(id).is_err())
                    .map(|(i, id)| (id, i as u64))
                    .collect::<Vec<_>>();
                order.extend((from..end).map(|i| (live[i], (members.len() + i) as u64)));
                order.sort_unstable();
                let (members, indices): (Vec<_>, Vec<_>) = order.into_iter().unzip();
                let batch = if columns.is_empty() {
                    rows.clone().ok_or(Error::PlanStale)?
                } else {
                    let block = EditBlock { columns, original: Vec::new(), indices };
                    let (_, merged) = block.merge(schema, rows.as_ref(), Some(&mut blobs)).await?;
                    blobs.flush().await?;
                    merged
                };
                let members = members
                    .into_iter()
                    .map(i64::try_from)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(runtime)?;
                let positions: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(members));
                let columns = schema
                    .iter()
                    .map(|f| f.name.as_str())
                    .zip(batch.columns().iter().cloned())
                    .chain([("__tl_position", positions)]);
                let output = RecordBatch::try_from_iter(columns).map_err(runtime)?;
                Ok(Some((output, (page + 1, end, live, rows, blobs))))
            }))
        };
        stream::once(init).try_flatten().boxed()
    }
}

impl RemoteInputs {
    pub fn rewrite_filter<'a>(
        &'a self,
        schema: &'a Schema,
        frames: BoxStream<'a, Result<RecordBatch>>,
        blobs: impl FnOnce() -> Result<WorkerBlobs<'a>>,
    ) -> Result<BoxStream<'a, Result<RecordBatch>>> {
        match self.selected.as_ref().and_then(|s| s.filtered.as_ref()) {
            Some(filter) => Ok(filter.rewrite(schema, frames, blobs()?)),
            None => Ok(frames),
        }
    }

    pub fn copies(&self, port: &str, schema: &Schema) -> BoxStream<'static, Result<(u64, RecordBatch)>> {
        let Some(plan) = self.selected.as_ref().and_then(|s| s.copies.get(port)) else {
            return stream::empty().boxed();
        };
        let RetainedCopies { steps, reads } = plan.clone();
        let schema = schema.clone();
        let state = (steps.into_iter(), [None::<(u64, RecordBatch)>, None], reads, schema);
        stream::try_unfold(state, |(mut steps, mut cache, reads, schema)| async move {
            let Some((before, key, range, _)) = steps.next() else { return Ok(None) };
            let slot = &mut cache[key as usize % 2];
            if slot.as_ref().is_none_or(|(index, _)| *index != key) {
                let grants = reads.get(&key).filter(|g| g.len() == schema.len()).ok_or(Error::PlanStale)?;
                let mut arrays = Vec::new();
                for grant in grants {
                    arrays.push(tl_columns::decode_column(grant.download().await?).await?);
                }
                let page = RecordBatch::try_from_iter(schema.iter().map(|f| f.name.as_str()).zip(arrays))
                    .map_err(tl_core::runtime)?;
                tl_columns::validate_batch(&schema, &page)?;
                *slot = Some((key, page));
            }
            let (_, page) = slot.as_ref().unwrap();
            if range.is_empty() || range.end > page.num_rows() {
                return Err(Error::PlanStale);
            }
            let data = page.slice(range.start, range.len());
            Ok(Some(((before, data), (steps, cache, reads, schema))))
        })
        .boxed()
    }
}
