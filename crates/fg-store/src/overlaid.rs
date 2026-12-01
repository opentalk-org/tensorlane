//! The partitions of an `OverlayTable` scan: a fragment's data rows with each computed column
//! overlaid from the newest cell per offset, and fragments merged in `_pos` order.

use crate::cellrun_io;
use crate::objstore::Store;
use crate::overlay::{ADDR, Recipe};
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray, UInt64Array, new_null_array,
};
use arrow_schema::{DataType, SchemaRef};
use datafusion::arrow::row::{Row, RowConverter, Rows, SortField};
use datafusion::error::DataFusionError::{self, External};
use datafusion::error::Result as DfResult;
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
        // By name: a stored column a recipe shadows is not in the overlay (`OverlayTable::new`).
        let data = self.projection.iter().enumerate().filter(|(_, i)| **i < self.data);
        let data: Vec<String> = data.map(|(j, _)| self.schema.field(j).name().clone()).collect();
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
                let (mut columns, mut data): (Vec<ArrayRef>, _) = (vec![], b.columns().iter());
                for i in &projection {
                    let ty = schema.field(columns.len()).data_type();
                    columns.push(match cells.iter().find(|c| c.0 == *i) {
                        _ if *i == job_at => Arc::new(StringArray::from(vec![job.as_deref(); b.num_rows()])),
                        Some((_, c)) => column(c, addr, ty)?,
                        None => data.next().expect("the data columns come in projection order").clone(),
                    });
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

/// One partition: one fragment, or with `_pos` (column `.1`) all of them merged in order. Each step
/// emits the smallest head's rows up to the next head's first `_pos` as a slice: fragments in order
/// pass whole, where DataFusion's merge copies every row into new batches.
#[derive(Clone, Debug)]
pub(crate) struct Merged(pub(crate) Vec<Part>, pub(crate) Option<usize>);

type Head = (Batches, Option<(Option<Rows>, RecordBatch, usize)>);

impl PartitionStream for Merged {
    fn schema(&self) -> &SchemaRef {
        &self.0[0].schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (parts, pos) = (self.0.clone(), self.1);
        let ty = pos.map_or(DataType::Null, |p| self.0[0].schema.field(p).data_type().clone());
        let opened = async move {
            let heads =
                try_join_all(parts.iter().map(Part::stream)).await.map_err(|e| External(Box::new(e)))?;
            let heads: Vec<Head> = heads.into_iter().map(|s| (s, None)).collect();
            let keys = RowConverter::new(vec![SortField::new(ty)])?;
            Ok::<_, DataFusionError>(stream::try_unfold((heads, keys), move |(mut heads, keys)| async move {
                Ok(next(&mut heads, &keys, pos).await?.map(|b| (b, (heads, keys))))
            }))
        };
        Box::pin(RecordBatchStreamAdapter::new(self.0[0].schema.clone(), stream::once(opened).try_flatten()))
    }
}

/// The smallest head's rows up to the next head's first `_pos`, after filling the empty heads.
async fn next(
    heads: &mut Vec<Head>,
    keys: &RowConverter,
    pos: Option<usize>,
) -> DfResult<Option<RecordBatch>> {
    let fill = heads.iter_mut().filter(|h| h.1.is_none()).map(|(s, head)| async move {
        while let Some(b) = s.try_next().await? {
            if b.num_rows() > 0 {
                let k = pos.map(|p| keys.convert_columns(&[b.column(p).clone()])).transpose()?;
                *head = Some((k, b, 0));
                break;
            }
        }
        Ok::<_, DataFusionError>(())
    });
    try_join_all(fill).await?;
    heads.retain(|h| h.1.is_some());
    fn row(k: &Option<Rows>, i: usize) -> Option<Row<'_>> {
        k.as_ref().map(|k| k.row(i))
    }
    let key = |i: usize| heads[i].1.as_ref().and_then(|(k, _, at)| row(k, *at));
    let Some(m) = (0..heads.len()).min_by_key(|&i| key(i)) else { return Ok(None) };
    let bound = (0..heads.len()).filter(|&i| i != m).map(key).min();
    let (k, b, at) = heads[m].1.as_ref().expect("filled");
    let end = (*at..b.num_rows()).find(|&i| bound.is_some_and(|x| row(k, i) > x)).unwrap_or(b.num_rows());
    let out = b.slice(*at, end - at);
    let h = &mut heads[m].1;
    *h = h.take().filter(|h| end < h.1.num_rows()).map(|(k, b, _)| (k, b, end));
    Ok(Some(out))
}

/// The `columns` and `_rowaddr` of fragment `f` of `t` (`size` bytes), an append's not yet committed
/// (`Notice::accepted`), as `tables::fragment_rows` reads it once committed over `at`: typed as the
/// table types them, a column the file lacks null. An error when the table lacks one.
pub async fn accepted(
    store: &Store,
    (t, f, size): (fg_model::ids::TableId, FileId, u64),
    at: (Option<u64>, Vec<File>, Vec<fg_model::record::Recipe>),
    columns: &[String],
) -> Result<RecordBatch> {
    let path = crate::tables::file_path(store, t, &format!("f{}", f.0));
    if size <= 1 << 20 {
        store.local.read_whole(&path); // one GET, as `local::read_small` reads committed fragments
    }
    let rows = crate::lancefile::read_file(store, &path, size, lance_io::ReadBatchParams::RangeFull).await?;
    let table = crate::overlay::addressed_provider(store, t, at.0, at.1, at.2).await?.schema();
    let addr = (0..rows.num_rows() as u32).map(|r| u64::from(RowAddr::new(f, r)));
    let (addr, mut fields, mut arrays): (ArrayRef, _, _) =
        (Arc::new(UInt64Array::from_iter_values(addr)), vec![], vec![]);
    for c in columns.iter().map(String::as_str).chain([ADDR]) {
        let field = table.field_with_name(c)?.clone();
        arrays.push(match (c, rows.column_by_name(c)) {
            (ADDR, _) => addr.clone(),
            (_, Some(a)) => crate::schema::cast(c, a, field.data_type())?,
            (_, None) => new_null_array(field.data_type(), rows.num_rows()),
        });
        fields.push(field);
    }
    Ok(RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays)?)
}
