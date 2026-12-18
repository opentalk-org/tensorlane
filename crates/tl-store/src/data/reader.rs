use super::{Block, Table, codec, table};
use crate::{ArtifactReader, Store, payload::location};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use std::{collections::VecDeque, sync::Arc};
use tl_core::{Error, Result, invalid};
use tl_storage::ObjectStore;
use tl_work::Scan;

#[derive(Default)]
struct Cursor {
    next: u64,
    buffered: VecDeque<Pending>,
}

struct Pending {
    rows: u64,
    positions: Option<Vec<u64>>,
    identities: Option<ArrayRef>,
    bytes: Vec<Bytes>,
}

pub(super) struct Projection {
    requested: Vec<usize>,
    // Only allocated for mixed or metadata projections.
    physical: Option<Vec<usize>>,
}

impl Projection {
    pub(super) fn bind(t: &mut Table, scan: &Scan<'_>) -> Result<Self> {
        let bad = || invalid("projection does not match stored schema");
        let width = t.schema.len();
        let (fields, extra) = scan.schema.split_at_checked(width).ok_or_else(bad)?;
        if t.schema.iter().zip(fields).any(|(f, g)| f.ty != g.ty || f.key != g.key)
            || (!extra.is_empty()
                && extra
                    .iter()
                    .map(|f| (f.name.as_str(), &f.ty, f.key))
                    .ne(tl_graph::ROW_COLUMNS.iter().map(|(name, ty)| (*name, ty, false))))
        {
            return Err(bad());
        }
        let mut metadata = false;
        for &i in scan.projection {
            if i >= scan.schema.len() {
                return Err(bad());
            }
            metadata |= i >= width;
        }
        t.schema.clone_from(scan.schema);
        let physical = metadata.then(|| scan.projection.iter().copied().filter(|&i| i < width).collect());
        Ok(Self { requested: scan.projection.to_vec(), physical })
    }
}

fn add_metadata(
    t: &Table,
    positions: &[u64],
    ids: Option<ArrayRef>,
    projection: &[usize],
    cols: &mut Vec<ArrayRef>,
) -> Result<()> {
    let mut ordinal = None;
    for (index, &column) in projection.iter().enumerate() {
        let Some(kind) = column.checked_sub(t.columns.len()) else { continue };
        let array = match kind {
            0 => ordinal.get_or_insert_with(|| {
                Arc::new(Int64Array::from_iter_values(positions.iter().map(|&p| p as i64))) as ArrayRef
            }),
            1 => ids.as_ref().ok_or(Error::PlanStale)?,
            _ => return Err(Error::PlanStale),
        };
        cols.insert(index, array.clone());
    }
    Ok(())
}

impl<S: ObjectStore> Store<S> {
    pub(super) async fn arrays(&self, block: &Block, projection: &[usize]) -> Result<Vec<ArrayRef>> {
        let locations = self.read(|tx, _| {
            projection
                .iter()
                .map(|&i| location(tx, block.columns.get(i).ok_or_else(|| invalid("invalid projection"))?))
                .collect::<Result<Vec<_>>>()
        })?;
        let mut cols = Vec::new();
        for bytes in self.ranges(&locations).await? {
            let array = codec::decode(bytes).await?;
            if array.len() as u64 != block.rows {
                return Err(Error::PlanStale);
            }
            cols.push(array)
        }
        Ok(cols)
    }
    // Coalesce only contiguous projected ranges. Keep compressed bytes
    // queued and decode a single record batch on each poll.
    async fn fill(&self, t: &Table, cursor: &mut Cursor, selection: &Projection) -> Result<()> {
        let projection = selection.physical.as_deref().unwrap_or(&selection.requested);
        let (rows, locations) = self.read(|tx, _| {
            let mut rows = Vec::new();
            let mut locations = Vec::new();
            let mut bytes = 0;
            let limit = (cursor.next + 64).min(t.root.blocks);
            for i in cursor.next..limit {
                let block = t.block(tx, i)?;
                if block.rows == 0 {
                    cursor.next = i + 1;
                    continue;
                }
                let page = projection
                    .iter()
                    .map(|&c| location(tx, &block.columns[c]))
                    .collect::<Result<Vec<_>>>()?;
                let weight = page.iter().map(|l| l.len).sum::<u64>();
                if !rows.is_empty()
                    && (bytes + weight > 16 * 1024 * 1024 || locations.len() + page.len() > 2048)
                {
                    break;
                }
                bytes += weight;
                locations.extend(page);
                let positions = if selection.physical.is_some() {
                    let ids = super::edits::ids(tx, &block)?;
                    if ids.len() as u64 != block.rows
                        || ids.iter().any(|&p| p >= t.next_id || p > i64::MAX as u64)
                    {
                        return Err(Error::PlanStale);
                    }
                    Some(ids)
                } else {
                    None
                };
                let identities = if selection.requested.contains(&(t.columns.len() + 1)) {
                    let positions = positions.as_deref().ok_or(Error::PlanStale)?;
                    Some(super::identity::display(tx, t, positions)?)
                } else {
                    None
                };
                rows.push((block.rows, positions, identities));
                cursor.next = i + 1;
            }
            Ok((rows, locations))
        })?;
        let mut bytes = self.ranges(&locations).await?.into_iter();
        for (rows, positions, identities) in rows {
            let bytes = bytes.by_ref().take(projection.len()).collect();
            cursor.buffered.push_back(Pending { rows, positions, identities, bytes });
        }
        Ok(())
    }
    async fn read_block(
        &self,
        t: &Table,
        Pending { rows, positions, identities, bytes }: Pending,
        projection: &[usize],
    ) -> Result<RecordBatch> {
        let mut cols = Vec::with_capacity(bytes.len());
        for b in bytes {
            let col = codec::decode(b).await?;
            if col.len() as u64 != rows {
                return Err(Error::PlanStale);
            }
            cols.push(col)
        }
        super::descriptors::refresh(self, &mut cols)?;
        if let Some(positions) = positions {
            add_metadata(t, &positions, identities, projection, &mut cols)?;
        }
        batch(t, projection, cols)
    }
    pub async fn compact(&self, root: &str, index: u64) -> Result<()> {
        let block = self.read(|tx, _| table(tx, root)?.block(tx, index))?;
        if block.rows == 0 {
            return Ok(());
        }
        let ids = block.columns;
        let locations =
            self.read(|tx, _| ids.iter().map(|id| location(tx, id)).collect::<Result<Vec<_>>>())?;
        let pack = ids.into_iter().zip(self.ranges(&locations).await?).collect::<Vec<_>>();
        self.upload("tables", &pack, true).await
    }
}
impl<S: ObjectStore + Clone + 'static> ArtifactReader for Store<S> {
    type Stream = BoxStream<'static, Result<RecordBatch>>;
    fn scan(&self, request: Scan<'_>) -> Self::Stream {
        let s = self.clone();
        let protection = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale);
        let t = self.read(|tx, _| {
            let mut t = table(tx, request.root)?;
            let projection = Projection::bind(&mut t, &request)?;
            Ok((t, projection, protection?))
        });
        stream::try_unfold((t, Cursor::default()), move |(t, mut cursor)| {
            let s = s.clone();
            async move {
                let (t, projection, guard) = t?;
                s.check_grants()?;
                if projection.requested.is_empty() {
                    let remaining = t.root.rows - cursor.next;
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let count = remaining.min(65_536);
                    let batch = counts(count as usize)?;
                    cursor.next += count;
                    return Ok(Some((batch, (Ok((t, projection, guard)), cursor))));
                }
                while cursor.buffered.is_empty() && cursor.next < t.root.blocks {
                    s.fill(&t, &mut cursor, &projection).await?;
                }
                let Some(block) = cursor.buffered.pop_front() else { return Ok(None) };
                let batch = s.read_block(&t, block, &projection.requested).await?;
                s.check_grants()?;
                Ok(Some((batch, (Ok((t, projection, guard)), cursor))))
            }
        })
        .boxed()
    }
}

#[path = "inspection.rs"]
mod inspection;
pub(crate) use inspection::InspectionBudget;

pub(super) fn counts(count: usize) -> Result<RecordBatch> {
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(count));
    RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
        .map_err(|e| Error::Schema(e.to_string()))
}
pub(super) fn batch(t: &Table, projection: &[usize], cols: Vec<ArrayRef>) -> Result<RecordBatch> {
    let fields = projection
        .iter()
        .zip(&cols)
        .map(|(&i, c)| Field::new(&t.schema[i].name, c.data_type().clone(), true))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| Error::Schema(e.to_string()))
}
