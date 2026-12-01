//! The one table provider of SQL, `scan` and `get`: a table version's fragments, one partition each
//! in `_pos` order, with each computed column overlaid from its cell runs. Per offset the newest run
//! under the recipe's key set wins (`fg_logic::order::overlay`); a failed cell, a run under another
//! key or no run reads as null. A partition reads its columns' cell runs and its data in parallel.
//! `col = …`, `col IN (…)` and comparison filters on `_id` or an `index=` column are pushed down (`index::hits`):
//! the key-map runs in the fragment tails are probed in one parallel round, and only the rows found
//! are taken (DataFusion re-checks them).

use crate::catalog::Catalog;
use crate::cellrun_io;
use crate::index::{self, Lookup};
use crate::objstore::Store;
use crate::tables::{Jobs, lance_version};
use arrow_array::{
    Array, ArrayRef, RecordBatch, RecordBatchOptions, StringArray, UInt64Array, new_null_array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::compute::interleave;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{self, File};
use fg_model::{Error, Result};
use futures::future::try_join_all;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::deps::datafusion;
use lance::table::format::Fragment;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A computed column: its name and its recipe's key set.
#[derive(Clone, Debug)]
struct Recipe {
    column: String,
    keys: Vec<Key>,
}

/// Which columns `OverlayTable::read` returns.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Columns<'a> {
    Data,
    All,
    Named(&'a [String]),
}

#[derive(Debug)]
pub(crate) struct OverlayTable {
    store: Store,
    t: TableId,
    /// `None` before the first commit.
    ds: Option<Arc<Dataset>>,
    schema: SchemaRef,
    /// The data columns come first; then one column per recipe, then `_job`.
    data: usize,
    recipes: Vec<Recipe>,
    files: Arc<Vec<File>>,
    jobs: Jobs,
}

impl OverlayTable {
    /// Table `t` at catalog version `version`, or at its head, with one query's `pending`
    /// recipes (`keep::pending`).
    pub(crate) async fn open(
        store: &Store,
        catalog: &Catalog,
        t: TableId,
        version: Option<u64>,
        pending: &[(String, Key)],
    ) -> Result<OverlayTable> {
        let with = |current| crate::keep::pending(current, t, pending);
        let version = match version {
            Some(v) => Some(v),
            None => catalog.head(t).await?,
        };
        let Some(v) = version else {
            let recipes = with(catalog.recipes(t).await?);
            let keeps = catalog.keep_map(&recipes).await?;
            return OverlayTable::new(store, t, None, vec![], recipes, &keeps).await;
        };
        let ((lance, jobs), files, recipes) =
            futures::try_join!(lance_version(catalog, t, v), catalog.files(t, v), catalog.recipes(t))?;
        let recipes = with(recipes);
        let keeps = catalog.keep_map(&recipes).await?;
        Ok(OverlayTable { jobs, ..OverlayTable::new(store, t, Some(lance), files, recipes, &keeps).await? })
    }

    /// Table `t` at Lance version `lance` (`None` before its first commit) with its committed
    /// `files` and current `recipes`: no catalog, so `_job` reads null.
    pub(crate) async fn new(
        store: &Store,
        t: TableId,
        lance: Option<u64>,
        files: Vec<File>,
        current: Vec<record::Recipe>,
        keeps: &std::collections::BTreeMap<Key, Vec<Key>>,
    ) -> Result<OverlayTable> {
        let ds = match lance {
            Some(v) => Some(Arc::new(store.dataset(t, v).await?)),
            None => None,
        };
        let mut fields: Vec<Field> = match &ds {
            Some(ds) => Schema::from(ds.schema()).fields.iter().map(|f| f.as_ref().clone()).collect(),
            None => vec![
                Field::new("_id", DataType::Utf8, true),
                Field::new("_pos", fg_model::ids::pos_type(), true),
            ],
        };
        let data = fields.len();
        let mut recipes = vec![];
        for (column, keys) in crate::keep::mask(&current, keeps) {
            let typed = files.iter().rev().find(|f| {
                f.column_name.as_ref() == Some(&column) && f.op_key.is_some_and(|k| keys.contains(&k))
            });
            let typed = typed.and_then(|f| f.value_type.as_deref());
            fields.push(crate::schema::field_of(&column, typed)?.with_nullable(true));
            recipes.push(Recipe { column, keys });
        }
        fields.push(Field::new(JOB, DataType::Utf8, true));
        let schema = Arc::new(Schema::new(fields));
        let (store, files) = (store.clone(), Arc::new(files));
        Ok(OverlayTable { store, t, ds, schema, data, recipes, files, jobs: Jobs::new() })
    }

    /// The same table with each row's address as its last column, `_rowaddr`.
    pub(crate) fn with_addr(mut self) -> Self {
        let mut fields = self.schema.fields().to_vec();
        fields.push(Arc::new(Field::new(ADDR, DataType::UInt64, false)));
        self.schema = Arc::new(Schema::new(fields));
        self
    }

    /// One fragment's partition over the columns `projection`, with `_rowaddr` last when `addr`,
    /// over its rows `rows` (all when `None`).
    fn part(
        &self,
        f: Fragment,
        projection: Vec<usize>,
        addr: bool,
        rows: Option<Vec<u32>>,
    ) -> DfResult<Part> {
        let mut fields = self.schema.project(&projection)?.fields().to_vec();
        if addr {
            fields.push(Arc::new(Field::new(ADDR, DataType::UInt64, false)));
        }
        let ds = self.ds.clone().expect("fragments come from a dataset");
        let (store, files, data, recipes) =
            (self.store.clone(), self.files.clone(), self.data, self.recipes.clone());
        let schema = Arc::new(Schema::new(fields));
        let file = self.files.iter().find(|x| x.id.0 == f.id && x.fragment == x.id);
        let job = file.and_then(|x| self.jobs.get(&x.version)).map(|j| j.to_string());
        Ok(Part { store, ds, fragment: f, files, data, recipes, job, projection, schema, addr, rows })
    }

    /// The rows `rows` (all when `None`) of fragment `id`: the columns `columns` (`Data`: the
    /// data columns, `All`: every column, `Named`: those), with `_rowaddr` last.
    pub(crate) async fn read(
        &self,
        id: FileId,
        columns: Columns<'_>,
        rows: Option<Vec<u32>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let ds = self.ds.as_ref().ok_or_else(|| Error::NotFound(format!("table {}", self.t.0)))?;
        let f = ds.fragments().iter().find(|f| f.id == id.0);
        let f = f.ok_or_else(|| Error::NotFound(format!("fragment {} of table {}", id.0, self.t.0)))?;
        let projection = match columns {
            Columns::Data => (0..self.data).collect(),
            Columns::All => (0..self.data + self.recipes.len()).collect(),
            Columns::Named(names) => names
                .iter()
                .filter(|n| *n != ADDR)
                .map(|n| self.schema.index_of(n).map_err(|_| Error::NotFound(format!("column {n}"))))
                .collect::<Result<_>>()?,
        };
        let part = self.part(f.clone(), projection, true, rows).map_err(df_error)?;
        Ok(part.stream().await?.map_err(df_error).boxed())
    }

    /// The live rows whose `column` matches `lookup` (see `index::hits`).
    pub(crate) async fn find(&self, column: &str, lookup: Lookup<Vec<ScalarValue>>) -> Result<index::Hits> {
        let Some(ds) = &self.ds else { return Ok(BTreeMap::new()) };
        let ty = self.schema.field_with_name(column)?.data_type();
        index::typed_hits(&self.store, self.t, ds, &self.files, column, ty, lookup).await
    }
}

pub(crate) fn df_error(e: DataFusionError) -> Error {
    Error::Failed(format!("scan: {e}"))
}

const ADDR: &str = "_rowaddr";
/// Each fragment's rows take the job of the version that committed it, never stored per row.
const JOB: &str = "_job";

#[async_trait]
impl TableProvider for OverlayTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        let pushed = |f: &&Expr| match index::lookup_of(f) {
            Some((c, _)) if index::indexed(&self.files, &c) => TableProviderFilterPushDown::Inexact,
            _ => TableProviderFilterPushDown::Unsupported,
        };
        Ok(filters.iter().map(pushed).collect())
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projection = projection.unwrap_or(&all).clone();
        let schema = Arc::new(self.schema.project(&projection)?);
        // `_rowaddr` (`with_addr`) comes from the scan, last.
        let at = self.data + self.recipes.len() + 1;
        let columns: Vec<usize> = projection.iter().copied().filter(|i| *i != at).collect();
        let addr = columns.len() < projection.len();
        if addr && projection.last() != Some(&at) {
            return Err(DataFusionError::Plan(format!("{ADDR} must be projected last")));
        }
        let fragments = self.ds.as_ref().map(|ds| ds.fragments().to_vec()).unwrap_or_default();
        // Several lookups are a conjunction: the rows that match each.
        let mut rows: Option<index::Hits> = None;
        let lookups =
            filters.iter().filter_map(index::lookup_of).filter(|(c, _)| index::indexed(&self.files, c));
        for (column, values) in lookups {
            let found =
                self.find(&column, values).await.map_err(|e| DataFusionError::External(Box::new(e)))?;
            rows = Some(rows.map(|had| index::both(had, &found)).unwrap_or(found));
        }
        let parts = fragments.into_iter().filter_map(|f| match &rows {
            None => Some(self.part(f, columns.clone(), addr, None)),
            Some(rows) => rows.get(&FileId(f.id)).map(|r| self.part(f, columns.clone(), addr, r.clone())),
        });
        let parts: Vec<_> =
            parts.map(|p| Ok(Arc::new(p?) as Arc<dyn PartitionStream>)).collect::<DfResult<_>>()?;
        if parts.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let pos = schema
            .index_of("_pos")
            .ok()
            .map(|i| PhysicalSortExpr::new_default(Arc::new(Column::new("_pos", i))));
        let ordering = pos.and_then(|p| LexOrdering::new([p]));
        Ok(Arc::new(StreamingTableExec::try_new(schema, parts, None, ordering, false, limit)?))
    }
}

/// One fragment's rows, overlaid.
#[derive(Clone, Debug)]
struct Part {
    store: Store,
    ds: Arc<Dataset>,
    fragment: Fragment,
    files: Arc<Vec<File>>,
    data: usize,
    recipes: Vec<Recipe>,
    job: Option<String>,
    projection: Vec<usize>,
    schema: SchemaRef,
    /// `_rowaddr` comes last.
    addr: bool,
    /// The offsets read, all when `None`.
    rows: Option<Vec<u32>>,
}

/// A computed column's cells on one fragment: its runs and the newest entry per offset.
struct Cells {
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
    async fn stream(&self) -> Result<Batches> {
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
    Ok(interleave(&sources, &indices)?)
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
