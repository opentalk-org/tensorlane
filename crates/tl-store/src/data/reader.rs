use super::{Block, Table, codec, table};
use crate::{ArtifactReader, Store, payload::location};
use arrow_array::{ArrayRef, RecordBatch};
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
    buffered: VecDeque<(u64, Vec<Bytes>)>,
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
    async fn fill(&self, t: &Table, cursor: &mut Cursor, projection: &[usize]) -> Result<()> {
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
                rows.push(block.rows);
                cursor.next = i + 1;
            }
            Ok((rows, locations))
        })?;
        let mut bytes = self.ranges(&locations).await?.into_iter();
        for n in rows {
            cursor.buffered.push_back((n, bytes.by_ref().take(projection.len()).collect()))
        }
        Ok(())
    }
    async fn read_block(
        &self,
        t: &Table,
        rows: u64,
        bytes: Vec<Bytes>,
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
        let fields = projection
            .iter()
            .zip(&cols)
            .map(|(&i, c)| Field::new(&t.schema[i].name, c.data_type().clone(), true))
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| Error::Schema(e.to_string()))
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
        let projection = request.projection.to_vec();
        let protection = self.readers.clone().try_read_owned().map_err(|_| Error::PlanStale);
        let t = self.read(|tx, _| {
            let mut t = table(tx, request.root)?;
            if t.schema.iter().map(|f| (&f.ty, f.key)).ne(request.schema.iter().map(|f| (&f.ty, f.key)))
                || projection.iter().any(|&i| i >= t.schema.len())
            {
                return Err(invalid("projection does not match stored schema"));
            }
            t.schema.clone_from(request.schema);
            Ok((t, protection?))
        });
        let projection = Arc::new(projection);
        stream::try_unfold((t, Cursor::default()), move |(t, mut cursor)| {
            let s = s.clone();
            let projection = projection.clone();
            async move {
                let (t, guard) = t?;
                if projection.is_empty() {
                    let remaining = t.root.rows - cursor.next;
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let count = remaining.min(65_536);
                    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(count as usize));
                    let batch =
                        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
                            .map_err(|e| Error::Schema(e.to_string()))?;
                    cursor.next += count;
                    return Ok(Some((batch, (Ok((t, guard)), cursor))));
                }
                while cursor.buffered.is_empty() && cursor.next < t.root.blocks {
                    s.fill(&t, &mut cursor, &projection).await?;
                }
                let Some((rows, bytes)) = cursor.buffered.pop_front() else { return Ok(None) };
                let batch = s.read_block(&t, rows, bytes, &projection).await?;
                Ok(Some((batch, (Ok((t, guard)), cursor))))
            }
        })
        .boxed()
    }
}
