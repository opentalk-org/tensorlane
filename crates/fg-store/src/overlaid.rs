//! One fragment of an `OverlayTable` scan: its data rows with each computed column overlaid from
//! the newest cell per offset, as one DataFusion partition.

use crate::cellrun_io;
use crate::objstore::Store;
use crate::overlay::{ADDR, Recipe};
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray, UInt64Array, new_null_array,
};
use arrow_schema::{DataType, SchemaRef};
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, RowAddr};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::deps::datafusion;
use lance::table::format::Fragment;
use std::sync::Arc;

/// One fragment's rows, overlaid.
#[derive(Clone, Debug)]
pub(crate) struct Part {
    pub(crate) store: Store,
    pub(crate) ds: Arc<Dataset>,
    pub(crate) fragment: Fragment,
    pub(crate) files: Arc<Vec<File>>,
    pub(crate) data: usize,
    pub(crate) recipes: Vec<Recipe>,
    pub(crate) job: Option<String>,
    pub(crate) projection: Vec<usize>,
    pub(crate) schema: SchemaRef,
    /// `_rowaddr` comes last.
    pub(crate) addr: bool,
    /// The offsets read, all when `None`.
    pub(crate) rows: Option<Vec<u32>>,
}

/// A computed column's cells on one fragment: its runs and the newest entry per offset.
pub(crate) struct Cells {
    runs: Vec<Arc<CellRun>>,
    newest: Vec<(u32, usize, usize)>,
}

type Batches = BoxStream<'static, DfResult<RecordBatch>>;

impl Part {
    async fn cells(&self, r: &Recipe) -> Result<Cells> {
        let id = FileId(self.fragment.id);
        let on = |f: &&File| f.fragment == id && f.id != id && f.column_name.as_ref() == Some(&r.column);
        let files = self.files.iter().filter(on).filter(|f| f.op_key.is_some_and(|k| r.keys.contains(&k)));
        let runs = try_join_all(files.map(|f| cellrun_io::read_cached(&self.store, f))).await?;
        let newest = fg_logic::order::overlay(&runs.iter().map(|r| r.as_ref()).collect::<Vec<_>>(), &r.keys);
        Ok(Cells { runs, newest })
    }

    /// The data columns of the projection with `_rowaddr` last.
    async fn data(&self) -> Result<Batches> {
        let names = |i: &usize| self.ds.schema().fields[*i].name.clone();
        let data: Vec<String> = self.projection.iter().filter(|i| **i < self.data).map(names).collect();
        let Some(rows) = &self.rows else {
            let mut scan = self.ds.scan();
            let scan =
                scan.with_fragments(vec![self.fragment.clone()]).project(&data).map_err(lance_error)?;
            let rows = scan.with_row_address().try_into_stream().await.map_err(lance_error)?;
            return Ok(rows.map_err(|e| DataFusionError::External(Box::new(e))).boxed());
        };
        let addrs: Vec<u64> =
            rows.iter().map(|o| u64::from(RowAddr::new(FileId(self.fragment.id), *o))).collect();
        let projection = self.ds.schema().project(&data).map_err(lance_error)?;
        let taken = self.ds.take_rows(&addrs, projection).await.map_err(lance_error)?;
        let mut columns: Vec<(String, ArrayRef)> =
            taken.schema().fields().iter().map(|f| f.name().clone()).zip(taken.columns().to_vec()).collect();
        columns.push((ADDR.into(), Arc::new(UInt64Array::from(addrs))));
        let batch = RecordBatch::try_from_iter(columns)?;
        Ok(stream::once(async { Ok(batch) }).boxed())
    }

    /// Reads every computed column's runs and the data in parallel.
    pub(crate) async fn stream(&self) -> Result<Batches> {
        let job_at = self.data + self.recipes.len();
        let computed = self.projection.iter().copied().filter(|i| (self.data..job_at).contains(i));
        let computed: Vec<usize> = computed.collect();
        let cells = computed.iter().map(|&i| async move {
            Ok::<_, Error>((i, Arc::new(self.cells(&self.recipes[i - self.data]).await?)))
        });
        let (cells, rows) = futures::try_join!(try_join_all(cells), self.data())?;
        let (schema, projection, with_addr) = (self.schema.clone(), self.projection.clone(), self.addr);
        let job = self.job.clone();
        Ok(rows
            .map(move |b| {
                let b = b?;
                let addr = b.column_by_name(ADDR).expect("read with row addresses");
                let addr = addr.as_any().downcast_ref::<UInt64Array>().expect("row addresses are u64");
                let mut columns: Vec<ArrayRef> = vec![];
                let mut next_data = 0;
                for i in &projection {
                    if *i == job_at {
                        columns.push(Arc::new(StringArray::from(vec![job.as_deref(); b.num_rows()])));
                        continue;
                    }
                    match cells.iter().find(|c| c.0 == *i) {
                        Some((_, c)) => {
                            columns.push(column(c, addr, schema.field(columns.len()).data_type())?)
                        }
                        None => {
                            columns.push(b.column(next_data).clone());
                            next_data += 1;
                        }
                    }
                }
                columns.extend(with_addr.then(|| Arc::new(addr.clone()) as ArrayRef));
                // `count(*)` projects no column, so batches carry their row count.
                let counted = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &counted)?)
            })
            .boxed())
    }
}

/// The column of `c` at the rows `addr`; rows without a successful cell are null.
fn column(c: &Cells, addr: &UInt64Array, ty: &DataType) -> DfResult<ArrayRef> {
    let null = new_null_array(ty, 1);
    let mut sources: Vec<&dyn Array> = vec![null.as_ref()];
    sources.extend(c.runs.iter().map(|r| r.values.as_ref()));
    let pick = |a: u64| {
        let o = a as u32;
        let i = c.newest.binary_search_by_key(&o, |e| e.0).ok()?;
        let (_, run, entry) = c.newest[i];
        let r = &c.runs[run];
        r.failed.binary_search(&o).is_err().then_some((run + 1, entry))
    };
    let indices: Vec<(usize, usize)> = addr.values().iter().map(|a| pick(*a).unwrap_or((0, 0))).collect();
    crate::schema::interleave("", &sources, &indices, Some(ty))
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

fn lance_error(e: lance::Error) -> Error {
    Error::Failed(format!("scan: {e}"))
}

impl PartitionStream for Part {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let this = self.clone();
        let rows =
            stream::once(
                async move { this.stream().await.map_err(|e| DataFusionError::External(Box::new(e))) },
            );
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows.try_flatten()))
    }
}

/// Fragments merged by `_pos` (column `pos`) into one ordered partition. Each step emits the
/// smallest head's rows up to the next head's first `_pos` as a slice: fragments in order pass
/// whole, where DataFusion's merge would copy every row into new batches.
#[derive(Clone, Debug)]
pub(crate) struct Merged {
    pub(crate) parts: Vec<Part>,
    pub(crate) pos: usize,
}

type Head = (Batches, Option<(RecordBatch, Rows, usize)>);

impl Merged {
    async fn stream(self) -> DfResult<Batches> {
        let opened = try_join_all(self.parts.iter().map(Part::stream)).await;
        let heads: Vec<Head> = opened
            .map_err(|e| DataFusionError::External(Box::new(e)))?
            .into_iter()
            .map(|s| (s, None))
            .collect();
        let keys = RowConverter::new(vec![SortField::new(
            self.parts[0].schema.field(self.pos).data_type().clone(),
        )])?;
        let pos = self.pos;
        Ok(stream::try_unfold((heads, keys), move |(mut heads, keys)| async move {
            let conv = &keys;
            let fill = heads.iter_mut().filter(|h| h.1.is_none()).map(|(s, head)| async move {
                while let Some(b) = s.next().await.transpose()? {
                    if b.num_rows() > 0 {
                        *head = Some((b.clone(), conv.convert_columns(&[b.column(pos).clone()])?, 0));
                        break;
                    }
                }
                Ok::<_, DataFusionError>(())
            });
            try_join_all(fill).await?;
            heads.retain(|h| h.1.is_some());
            let key = |i: usize| heads[i].1.as_ref().map(|(_, k, at)| k.row(*at)).expect("filled");
            let Some(m) = (0..heads.len()).min_by_key(|&i| key(i)) else { return Ok(None) };
            let (b, k, at) = heads[m].1.as_ref().expect("filled");
            let (mut lo, mut hi) = (*at, b.num_rows());
            if let Some(bound) = (0..heads.len()).filter(|&i| i != m).map(key).min() {
                while lo < hi {
                    let mid = (lo + hi) / 2;
                    if k.row(mid) <= bound { lo = mid + 1 } else { hi = mid }
                }
            }
            let out = b.slice(*at, lo - at);
            let done = lo == b.num_rows();
            match &mut heads[m].1 {
                Some(h) if !done => h.2 = lo,
                head => *head = None,
            }
            Ok(Some((out, (heads, keys))))
        })
        .boxed())
    }
}

impl PartitionStream for Merged {
    fn schema(&self) -> &SchemaRef {
        &self.parts[0].schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let rows = stream::once(self.clone().stream());
        Box::pin(RecordBatchStreamAdapter::new(self.parts[0].schema.clone(), rows.try_flatten()))
    }
}
