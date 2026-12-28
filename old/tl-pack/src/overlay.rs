//! A rollback or a shifted suffix may bridge two physical cuts. Describe
//! those logical columns as flat slices of already sealed artifacts, and the
//! integer bounds a block carries for pruning.
use arrow_array::{ArrayRef, RecordBatch};
use arrow_select::interleave::interleave;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tl_catalog::TableRoot;
use tl_core::{Error, Map, Result};
use tl_run::ArtifactId;

const BLOCK: usize = TableRoot::BLOCK_ROWS;

pub type OverlayColumns = Map<usize, OverlaySlices>;

type Span = (u16, u16, u16);

#[derive(Default, Clone)]
pub struct OverlaySlices {
    pub parts: Vec<ArtifactId>,
    /// Physical column index, source row and cumulative visible end.
    pub spans: Arc<Vec<Span>>,
}

impl OverlaySlices {
    /// Adds `width` rows of one artifact from `start` after the last span.
    pub fn append(&mut self, id: &ArtifactId, start: u16, width: u16) -> Result<()> {
        let n = self.parts.iter().position(|i| i == id).unwrap_or_else(|| {
            self.parts.push(id.clone());
            self.parts.len() - 1
        });
        let len = self.spans.len();
        let end = self.spans.last().map_or(0, |s| s.2);
        let next = end.checked_add(width).filter(|&n| n <= BLOCK as u16).ok_or(Error::PlanStale)?;
        // Keep one span for adjacent pieces of the same original artifact.
        let prior = if len > 1 { self.spans[len - 2].2 } else { 0 };
        let spans = Arc::make_mut(&mut self.spans);
        if let Some((source, offset, old)) = spans.last_mut()
            && *source as usize == n
            && *offset + (end - prior) == start
        {
            *old = next;
        } else {
            spans.push((n as u16, start, next));
        }
        Ok(())
    }

    /// The selected rows of the parts `input` yields in order.
    pub async fn assemble(
        &self,
        rows: u64,
        compact: bool,
        input: impl futures::Stream<Item = Result<ArrayRef>>,
    ) -> Result<ArrayRef> {
        use futures::TryStreamExt;
        let mut input = std::pin::pin!(input);
        let mut picks = Vec::with_capacity(rows.min(BLOCK as u64) as usize);
        for &(part, start, end) in self.spans.iter() {
            let width = (end as usize).checked_sub(picks.len()).ok_or(Error::PlanStale)?;
            let n = part as usize;
            let limit = start as usize + width;
            if end as usize > BLOCK || n >= self.parts.len() || limit > BLOCK {
                return Err(Error::PlanStale);
            }
            picks.extend((start as usize..limit).map(|pos| (n, pos)));
        }
        if picks.len() as u64 != rows {
            return Err(Error::PlanStale);
        }
        let mut gather = if compact {
            let mut take = vec![Vec::<u32>::new(); self.parts.len()];
            for (part, row) in &mut picks {
                let indices = &mut take[*part];
                indices.push(*row as u32);
                *row = indices.len() - 1;
            }
            Some(take.into_iter())
        } else {
            None
        };
        let mut arrays = Vec::with_capacity(self.parts.len());
        for _ in &self.parts {
            let raw = input.try_next().await?.ok_or(Error::PlanStale)?;
            let array = if let Some(gather) = &mut gather {
                let rows = arrow_array::UInt32Array::from(gather.next().ok_or(Error::PlanStale)?);
                arrow_select::take::take(
                    &raw,
                    &rows,
                    Some(arrow_select::take::TakeOptions { check_bounds: true }),
                )
                .map_err(|e| Error::Schema(e.to_string()))?
            } else {
                raw
            };
            arrays.push(array);
        }
        if gather.is_none() && picks.iter().any(|&(n, pos)| pos >= arrays[n].len()) {
            return Err(Error::PlanStale);
        }
        let values = arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
        interleave(&values, &picks).map_err(|e| Error::Schema(e.to_string()))
    }
}

// A wide result commonly has the same row choices on every column. Store
// each distinct sequence once and keep it shared when the block is opened.
#[derive(Serialize, Deserialize)]
struct Layout<P, O> {
    columns: Map<usize, (usize, P)>,
    order: Vec<O>,
}

pub fn serialize_overlay<S: serde::Serializer>(
    columns: &OverlayColumns,
    out: S,
) -> std::result::Result<S::Ok, S::Error> {
    let mut slots = Map::new();
    let mut order = Vec::new();
    let columns = columns
        .iter()
        .map(|(i, value)| {
            let spans = value.spans.as_slice();
            let slot = slots.entry(spans).or_insert_with(|| {
                order.push(spans);
                order.len() - 1
            });
            (*i, (*slot, &value.parts))
        })
        .collect();
    Layout { columns, order }.serialize(out)
}

pub fn deserialize_overlay<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> std::result::Result<OverlayColumns, D::Error> {
    let layout = Layout::<Vec<ArtifactId>, Vec<Span>>::deserialize(input)?;
    let order: Vec<_> = layout.order.into_iter().map(Arc::new).collect();
    layout
        .columns
        .into_iter()
        .map(|(i, (slot, parts))| {
            let spans = order
                .get(slot)
                .ok_or_else(|| <D::Error as serde::de::Error>::custom("missing column order"))?;
            Ok((i, OverlaySlices { parts, spans: spans.clone() }))
        })
        .collect()
}

// Bind pruning evidence to the exact immutable column. A replacement,
// patch or undo can carry the old block header while changing its values.
// Such a mismatch must force a read of the effective column.
#[derive(Clone, Serialize, Deserialize)]
pub struct ColumnBounds(pub usize, pub ArtifactId, pub i64, pub i64);

impl ColumnBounds {
    pub const WIDTH: usize = 32;
    pub fn collect<'a>(page: &RecordBatch, ids: impl Iterator<Item = &'a ArtifactId>) -> Vec<Self> {
        page.columns()
            .iter()
            .zip(ids)
            .take(Self::WIDTH)
            .enumerate()
            .filter_map(|(i, (column, id))| {
                // Timestamps are stored as i64 microseconds; NULLs never match a bound.
                let mut values: Box<dyn Iterator<Item = i64>> = match column.data_type() {
                    arrow_schema::DataType::Int64 => {
                        Box::new(column.as_any().downcast_ref::<arrow_array::Int64Array>()?.iter().flatten())
                    }
                    arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => Box::new(
                        column
                            .as_any()
                            .downcast_ref::<arrow_array::TimestampMicrosecondArray>()?
                            .iter()
                            .flatten(),
                    ),
                    _ => return None,
                };
                let first = values.next()?;
                let (lo, hi) = values.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
                Some(Self(i, id.clone(), lo, hi))
            })
            .collect()
    }
}
