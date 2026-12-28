use crate::{
    table::{Block, Table},
    tables::{Tables, tables},
};
use arrow_array::{ArrayRef, RecordBatch};
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use std::collections::VecDeque;
pub(super) use tl_columns::{append_metadata, count_batch, project_batch};
use tl_core::{Error, Result, invalid};
use tl_owner::{Owner, payload_location};
use tl_pack::{ArtifactReader, Location};
use tl_storage::ObjectStore;
use tl_work::Scan;

#[derive(Default)]
struct Cursor {
    prune: Option<crate::table::Pruning>,
    // Per-scan SQL pushdown, checked in addition to the access window.
    filter: Option<tl_work::Prune>,
    next: u64,
    buffered: VecDeque<Pending>,
    /// Further parts of a block whose stored byte values were resolved.
    resolved: VecDeque<RecordBatch>,
}

struct Pending {
    rows: u64,
    positions: Option<Vec<u64>>,
    identities: Option<ArrayRef>,
    data: Projected,
    slices: crate::overlay::OverlayColumns,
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

const PREFETCH: u64 = 16 * 1024 * 1024;

/// Mixed cuts can reference many large original ranges but retain very
/// few rows from each. In that case fetch and compact a range at a time.
pub(super) enum Projected {
    Ready(std::vec::IntoIter<Bytes>),
    Deferred(std::vec::IntoIter<Location>),
}

impl Projected {
    pub(super) async fn next<S: ObjectStore>(&mut self, store: &Owner<S>) -> Result<ArrayRef> {
        let data = match self {
            Self::Ready(bytes) => bytes.next(),
            Self::Deferred(parts) => {
                let part = parts.next().ok_or(Error::PlanStale)?;
                store.ranges(&[part]).await?.pop()
            }
        };
        tl_columns::decode_column(data.ok_or(Error::PlanStale)?).await
    }
    fn len(&self) -> usize {
        match self {
            Self::Ready(bytes) => bytes.len(),
            Self::Deferred(parts) => parts.len(),
        }
    }
}

async fn decode<S: ObjectStore>(
    store: &Owner<S>,
    mut data: Projected,
    slices: &crate::overlay::OverlayColumns,
    rows: u64,
    projection: impl Iterator<Item = usize>,
) -> Result<Vec<ArrayRef>> {
    let mut cols = Vec::with_capacity(data.len());
    for column in projection {
        let col = if let Some(source) = slices.get(&column) {
            crate::overlay::select(source, store, &mut data, rows).await?
        } else {
            data.next(store).await?
        };
        if col.len() as u64 != rows {
            return Err(Error::PlanStale);
        }
        cols.push(col);
    }
    if data.len() != 0 {
        return Err(Error::PlanStale);
    }
    Ok(cols)
}

impl<S: ObjectStore> Tables<'_, S> {
    pub(super) async fn arrays(self, block: &Block, projection: &[usize]) -> Result<Vec<ArrayRef>> {
        let locations = self.owner.read(|tx, _| block.locations(tx, projection))?;
        let data = if !block.slices.is_empty() && locations.iter().map(|l| l.len).sum::<u64>() > PREFETCH {
            Projected::Deferred(locations.into_iter())
        } else {
            Projected::Ready(self.owner.ranges(&locations).await?.into_iter())
        };
        decode(self.owner, data, &block.slices, block.rows, projection.iter().copied()).await
    }
    // Coalesce only contiguous projected ranges. Keep compressed bytes
    // queued and decode a single record batch on each poll.
    async fn fill(self, t: &Table, cursor: &mut Cursor, selection: &Projection) -> Result<()> {
        let projection = selection.physical.as_deref().unwrap_or(&selection.requested);
        let (rows, locations) = self.owner.read(|tx, _| {
            let mut rows = Vec::new();
            let mut locations = Vec::new();
            let mut bytes = 0;
            let limit = (cursor.next + 64).min(t.root.blocks);
            let key = cursor.prune.as_ref().map(|p| p.key(tx, t)).transpose()?.flatten();
            for i in cursor.next..limit {
                let block = t.block(tx, i)?;
                if block.rows == 0
                    || match &cursor.prune {
                        Some(p) => p.excludes(tx, key.as_ref(), i, &block)?,
                        None => false,
                    }
                    || cursor.filter.as_ref().is_some_and(|f| f.excludes(&|i| block.extrema(i)))
                {
                    cursor.next = i + 1;
                    continue;
                }
                let page = block.locations(tx, projection)?;
                let weight = page.iter().map(|l| l.len).sum::<u64>();
                if !rows.is_empty() && (bytes + weight > PREFETCH || locations.len() + page.len() > 2048) {
                    break;
                }
                bytes += weight;
                let n = page.len();
                let deferred = if !block.slices.is_empty() && weight > PREFETCH {
                    Some(Projected::Deferred(page.into_iter()))
                } else {
                    locations.extend(page);
                    None
                };
                let positions = if selection.physical.is_some() {
                    let ids = block.row_ids(tx)?;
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
                    Some(crate::identity::display_ids(tx, t, positions)?)
                } else {
                    None
                };
                rows.push((block.rows, positions, identities, n, deferred, block.slices));
                cursor.next = i + 1;
            }
            Ok((rows, locations))
        })?;
        let mut bytes = self.owner.ranges(&locations).await?.into_iter();
        for (rows, positions, identities, n, deferred, slices) in rows {
            let data = deferred
                .unwrap_or_else(|| Projected::Ready(bytes.by_ref().take(n).collect::<Vec<_>>().into_iter()));
            cursor.buffered.push_back(Pending { rows, positions, identities, data, slices });
        }
        Ok(())
    }
    async fn read_block(
        self,
        t: &Table,
        Pending { rows, positions, identities, data, slices }: Pending,
        projection: &[usize],
    ) -> Result<RecordBatch> {
        let projected = projection.iter().copied().filter(|&i| i < t.columns.len());
        let mut cols = decode(self.owner, data, &slices, rows, projected).await?;
        crate::descriptors::refresh_descriptors(self.owner, &mut cols)?;
        if let Some(positions) = positions {
            append_metadata(t.columns.len(), &positions, identities, projection, &mut cols)?;
        }
        project_batch(&t.schema, projection, cols)
    }
    pub async fn compact(self, root: &str, index: u64) -> Result<()> {
        let _hold = self.owner.reading()?;
        let block = self.owner.read(|tx, _| Table::open(tx, root)?.block(tx, index))?;
        if block.rows == 0 {
            return Ok(());
        }
        let ids = block.artifacts().cloned().collect::<Vec<_>>();
        let locations = self
            .owner
            .read(|tx, _| ids.iter().map(|id| payload_location(tx, id)).collect::<Result<Vec<_>>>())?;
        self.repack("tables", ids, locations).await
    }

    pub async fn repack(
        self,
        kind: &str,
        ids: Vec<tl_run::ArtifactId>,
        locations: Vec<Location>,
    ) -> Result<()> {
        if ids.len() != locations.len() {
            return Err(Error::PlanStale);
        }
        let mut start = 0;
        let mut ids = ids.into_iter();
        while start < locations.len() {
            let mut end = start + 1;
            let mut bytes = locations[start].len;
            while end < locations.len() && bytes + locations[end].len <= 128 * 1024 * 1024 {
                bytes += locations[end].len;
                end += 1;
            }
            let data = self.owner.ranges(&locations[start..end]).await?;
            let pack = ids.by_ref().take(end - start).zip(data).collect::<Vec<_>>();
            self.owner.upload(kind, &pack, true).await?;
            start = end;
        }
        Ok(())
    }
}
impl<S: ObjectStore + Clone + 'static> ArtifactReader for Tables<'_, S> {
    type Stream = BoxStream<'static, Result<RecordBatch>>;
    fn scan(&self, request: Scan<'_>) -> Self::Stream {
        self.scan_window(request, None, None)
    }
    /// Skip blocks whose trusted Int64 extrema cannot satisfy `prune`.
    fn scan_pruned(&self, request: Scan<'_>, prune: Option<&tl_work::Prune>) -> Self::Stream {
        self.scan_window(request, None, prune.cloned())
    }
}
impl<S: ObjectStore + Clone + 'static> Tables<'_, S> {
    pub fn scan_window(
        self,
        request: Scan<'_>,
        window: Option<crate::table::Pruning>,
        filter: Option<tl_work::Prune>,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let s = self.owner.clone();
        let mut initial = Cursor::default();
        let protection = self.owner.reading();
        let t = self.owner.read(|tx, _| {
            let mut t = Table::open(tx, request.root)?;
            let projection = Projection::bind(&mut t, &request)?;
            if let Some(crate::table::Pruning::Blocks(range)) = &window {
                if range.end > t.root.blocks || range.start > range.end {
                    return Err(Error::PlanStale);
                }
                initial.next = range.start;
                t.root.blocks = range.end;
            }
            initial.prune = window;
            initial.filter = filter;
            Ok((t, projection, protection?))
        });
        stream::try_unfold((t, initial), move |(t, mut cursor)| {
            let s = s.clone();
            async move {
                let (t, projection, guard) = t?;
                s.check_grants()?;
                if let Some(batch) = cursor.resolved.pop_front() {
                    return Ok(Some((batch, (Ok((t, projection, guard)), cursor))));
                }
                if projection.requested.is_empty() && cursor.prune.is_none() && cursor.filter.is_none() {
                    let remaining = t.root.rows - cursor.next;
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let count = remaining.min(65_536);
                    let batch = count_batch(count as usize)?;
                    cursor.next += count;
                    return Ok(Some((batch, (Ok((t, projection, guard)), cursor))));
                }
                while cursor.buffered.is_empty() && cursor.next < t.root.blocks {
                    tables(&s).fill(&t, &mut cursor, &projection).await?;
                }
                let Some(block) = cursor.buffered.pop_front() else { return Ok(None) };
                let batch = if projection.requested.is_empty() {
                    count_batch(block.rows as usize)?
                } else {
                    let batch = tables(&s).read_block(&t, block, &projection.requested).await?;
                    let mut parts =
                        crate::descriptors::resolve_bytes(&s, &t.schema, &projection.requested, batch)
                            .await?;
                    let first = parts.remove(0);
                    cursor.resolved.extend(parts);
                    first
                };
                s.check_grants()?;
                Ok(Some((batch, (Ok((t, projection, guard)), cursor))))
            }
        })
        .boxed()
    }
}

#[path = "inspection.rs"]
mod inspection;
