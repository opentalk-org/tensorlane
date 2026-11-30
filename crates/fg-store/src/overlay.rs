//! The one table provider of SQL, `scan` and `get`: a table version's fragments, one partition each
//! in `_pos` order, with each computed column overlaid from its cell runs. Per offset the newest run
//! under the recipe's key set wins (`fg_logic::order::overlay`); a failed cell, a run under another
//! key or no run reads as null.

use crate::catalog::Catalog;
use crate::cellrun_io;
use crate::objstore::Store;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt64Array, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::arrow::compute::interleave;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::record::{self, File};
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::deps::datafusion;
use lance::table::format::Fragment;
use std::sync::Arc;

/// A computed column: its name and its recipe's key set.
#[derive(Clone, Debug)]
struct Recipe {
    column: String,
    keys: Vec<Key>,
}

#[derive(Debug)]
pub(crate) struct OverlayTable {
    store: Store,
    /// `None` before the first commit.
    ds: Option<Arc<Dataset>>,
    schema: SchemaRef,
    /// The data columns come first; then one column per recipe.
    data: usize,
    recipes: Vec<Recipe>,
    files: Arc<Vec<File>>,
}

impl OverlayTable {
    /// Table `t` at `version`, or at its head.
    pub(crate) async fn open(
        store: &Store,
        catalog: &Catalog,
        t: TableId,
        version: Option<u64>,
    ) -> Result<OverlayTable> {
        let version = match version {
            Some(v) => Some(v),
            None => catalog.head(t).await?,
        };
        let files = match version {
            Some(v) => catalog.files(t, v).await?,
            None => vec![],
        };
        OverlayTable::new(store, t, version, files, catalog.recipes(t).await?).await
    }

    /// Table `t` at `version` (`None` before its first commit) with its committed `files` and
    /// current `recipes`: no catalog.
    async fn new(
        store: &Store,
        t: TableId,
        version: Option<u64>,
        files: Vec<File>,
        current: Vec<record::Recipe>,
    ) -> Result<OverlayTable> {
        let ds = match version {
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
        for r in current {
            let typed = files
                .iter()
                .rev()
                .find(|f| f.column_name.as_ref() == Some(&r.column_name) && f.op_key == Some(r.op_key));
            let ty = typed.and_then(|f| f.value_type.as_deref()).unwrap_or("Null");
            let ty: DataType = ty.parse().map_err(|e| Error::Corrupt(format!("cell type {ty}: {e}")))?;
            fields.push(Field::new(&r.column_name, ty, true));
            recipes.push(Recipe { column: r.column_name, keys: vec![r.op_key] });
        }
        let schema = Arc::new(Schema::new(fields));
        Ok(OverlayTable { store: store.clone(), ds, schema, data, recipes, files: Arc::new(files) })
    }

    /// One fragment's partition over the columns `projection`, with `_rowaddr` last when `addr`.
    fn part(&self, f: Fragment, projection: Vec<usize>, addr: bool) -> DfResult<Part> {
        let mut fields = self.schema.project(&projection)?.fields().to_vec();
        if addr {
            fields.push(Arc::new(Field::new(ADDR, DataType::UInt64, false)));
        }
        let ds = self.ds.clone().expect("fragments come from a dataset");
        let (store, files, data, recipes) =
            (self.store.clone(), self.files.clone(), self.data, self.recipes.clone());
        let schema = Arc::new(Schema::new(fields));
        Ok(Part { store, ds, fragment: f, files, data, recipes, projection, schema, addr })
    }
}

const ADDR: &str = "_rowaddr";

/// The rows of `fragment` of `t` at `version` with their addresses: every column, computed ones
/// overlaid from `files` under `recipes`, then `_rowaddr`.
pub(crate) async fn fragment(
    store: &Store,
    t: TableId,
    version: u64,
    fragment: FileId,
    files: Vec<File>,
    recipes: Vec<record::Recipe>,
) -> Result<impl futures::Stream<Item = Result<RecordBatch>> + use<>> {
    let table = OverlayTable::new(store, t, Some(version), files, recipes).await?;
    let ds = table.ds.as_ref().expect("a version has a dataset");
    let f = ds.fragments().iter().find(|f| f.id == fragment.0);
    let f = f.ok_or_else(|| Error::NotFound(format!("fragment {} of table {}", fragment.0, t.0)))?;
    let all = (0..table.schema.fields().len()).collect();
    let part = table.part(f.clone(), all, true).map_err(|e| Error::Failed(e.to_string()))?;
    Ok(part.stream().await?.map_err(|e| Error::Failed(e.to_string())))
}

#[async_trait]
impl TableProvider for OverlayTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let projection = projection.unwrap_or(&all).clone();
        let schema = Arc::new(self.schema.project(&projection)?);
        let fragments = self.ds.as_ref().map(|ds| ds.fragments().to_vec()).unwrap_or_default();
        let part = |f| Ok(Arc::new(self.part(f, projection.clone(), false)?) as Arc<dyn PartitionStream>);
        let parts = fragments.into_iter().map(part).collect::<DfResult<_>>()?;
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
    projection: Vec<usize>,
    schema: SchemaRef,
    /// `_rowaddr` comes last.
    addr: bool,
}

/// A computed column's cells on one fragment: its runs and the newest entry per offset.
struct Cells {
    runs: Vec<CellRun>,
    newest: Vec<(u32, usize, usize)>,
}

impl Part {
    async fn cells(&self, r: &Recipe) -> Result<Cells> {
        let id = fg_model::ids::FileId(self.fragment.id);
        let on = |f: &&File| f.fragment == id && f.id != id && f.column_name.as_ref() == Some(&r.column);
        let files = self.files.iter().filter(on).filter(|f| f.op_key.is_some_and(|k| r.keys.contains(&k)));
        let runs: Vec<CellRun> =
            futures::future::try_join_all(files.map(|f| cellrun_io::read(&self.store, f))).await?;
        let newest = fg_logic::order::overlay(&runs.iter().collect::<Vec<_>>(), &r.keys);
        Ok(Cells { runs, newest })
    }

    async fn stream(&self) -> Result<impl futures::Stream<Item = DfResult<RecordBatch>> + use<>> {
        let names = |i: &usize| self.ds.schema().fields[*i].name.clone();
        let data: Vec<String> = self.projection.iter().filter(|i| **i < self.data).map(names).collect();
        let mut cells = vec![];
        for &i in self.projection.iter().filter(|i| **i >= self.data) {
            cells.push((i, Arc::new(self.cells(&self.recipes[i - self.data]).await?)));
        }
        let mut scan = self.ds.scan();
        let scan = scan.with_fragments(vec![self.fragment.clone()]).project(&data).ctx_df()?;
        let rows = scan.with_row_address().try_into_stream().await.ctx_df()?;
        let (schema, projection, with_addr) = (self.schema.clone(), self.projection.clone(), self.addr);
        Ok(rows.map(move |b| {
            let b = b?;
            let addr = b.column_by_name(ADDR).expect("scanned with row addresses");
            let addr = addr.as_any().downcast_ref::<UInt64Array>().expect("row addresses are u64");
            let mut columns: Vec<ArrayRef> = vec![];
            let mut next_data = 0;
            for i in &projection {
                match cells.iter().find(|c| c.0 == *i) {
                    Some((_, c)) => columns.push(column(c, addr, schema.field(columns.len()).data_type())?),
                    None => {
                        columns.push(b.column(next_data).clone());
                        next_data += 1;
                    }
                }
            }
            if with_addr {
                columns.push(Arc::new(addr.clone()));
            }
            Ok(RecordBatch::try_new_with_options(schema.clone(), columns, &counted(b.num_rows()))?)
        }))
    }
}

/// `count(*)` projects no column, so batches carry their row count.
fn counted(n: usize) -> RecordBatchOptions {
    RecordBatchOptions::new().with_row_count(Some(n))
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

trait CtxDf<T> {
    fn ctx_df(self) -> Result<T>;
}

impl<T> CtxDf<T> for lance::Result<T> {
    fn ctx_df(self) -> Result<T> {
        self.map_err(|e| Error::Failed(format!("scan: {e}")))
    }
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
