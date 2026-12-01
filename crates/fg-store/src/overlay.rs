//! The one table provider of SQL, `scan` and `get`: a table version's fragments, one partition each
//! or with `_pos` one merged in order (`Merged`), with each computed column overlaid from its cell runs. Per offset the newest run
//! under the recipe's key set wins (`fg_logic::order::overlay`); a failed cell, a run under another
//! key or no run reads as null. A partition reads its columns' cell runs and its data in parallel.
//! `col = …`, `col IN (…)` and comparison filters on `_id` or an `index=` column are pushed down (`index::hits`):
//! the key-map runs in the fragment tails are probed in one parallel round, and only the rows found
//! are taken (DataFusion re-checks them).

use crate::Ctx;
use crate::catalog::{Catalog, on};
use crate::index::{self, Lookup};
use crate::keep;
use crate::objstore::Store;
use crate::overlaid::{Merged, Part};
use crate::tables::{Jobs, lance_version};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{self, File};
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::deps::datafusion;
use lance::table::format::Fragment;
use std::collections::BTreeMap;
use std::sync::Arc;

/// A computed column: its name and its recipe's key set.
#[derive(Clone, Debug)]
pub(crate) struct Recipe {
    pub(crate) column: String,
    pub(crate) keys: Vec<Key>,
}

/// A recipe's keeps (`keep::mask`) and its op's declared field (`keep::declared`), by column.
pub(crate) type Known<'a> = (&'a BTreeMap<Key, Vec<Key>>, &'a BTreeMap<String, String>);
/// No keeps and no declared fields.
pub(crate) const PLAIN: Known<'static> = (&BTreeMap::new(), &BTreeMap::new());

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

/// The user columns the table writers of `t` copy, from their sources at their heads (a source
/// with none yet: from its own writers); `seen` stops a cycle of copies.
fn copied<'a>(
    store: &'a Store,
    catalog: &'a Catalog,
    t: TableId,
    seen: &'a mut Vec<TableId>,
) -> futures::future::BoxFuture<'a, Result<Vec<arrow_schema::FieldRef>>> {
    Box::pin(async move {
        let sql = "SELECT name FROM writers WHERE table_id = $1 AND dropped IS NULL AND column_name IS NULL";
        let names: Vec<String> =
            on!(catalog, p => sqlx::query_scalar(sql).bind(t).fetch_all(p).await).ctx("catalog")?;
        let tables = catalog.tables().await?;
        let mut out: Vec<arrow_schema::FieldRef> = vec![];
        for source in tables.iter().filter(|x| names.contains(&x.name)).map(|x| x.id) {
            if seen.contains(&source) {
                continue;
            }
            seen.push(source);
            let fields = match catalog.head(source).await? {
                Some(_) => {
                    let s = OverlayTable::open(store, catalog, source, None, &[]).await?.schema;
                    s.fields().iter().cloned().collect()
                }
                None => copied(store, catalog, source, seen).await?,
            };
            for f in fields {
                if !f.name().starts_with('_') && !out.iter().any(|g| g.name() == f.name()) {
                    out.push(f.as_ref().clone().with_nullable(true).into());
                }
            }
        }
        Ok(out)
    })
}

impl OverlayTable {
    /// Table `t` at catalog version `version`, or at its head, with one query's `pending`
    /// recipes (`keep::pending`). An earlier version than the head reads each computed column
    /// under the recipe of its newest cell run then: the one its cells were last computed with.
    pub(crate) async fn open(
        store: &Store,
        catalog: &Catalog,
        t: TableId,
        version: Option<u64>,
        pending: &[(String, Key)],
    ) -> Result<OverlayTable> {
        let (head, current) = futures::try_join!(catalog.head(t), catalog.recipes(t))?;
        let recipes = keep::pending(current.clone(), t, pending);
        let Some(v) = version.or(head) else {
            let (keeps, declared) = keep::known(catalog, &recipes).await?;
            let mut empty = OverlayTable::new(store, t, None, vec![], recipes, (&keeps, &declared)).await?;
            // A writers' table shows the columns its first commit brings: its sources' (a view
            // over it plans in the run that first writes it), `_parent` and `_source`.
            let sql = "SELECT count(*) FROM writers WHERE table_id = $1 AND dropped IS NULL";
            let writers: i64 =
                on!(catalog, p => sqlx::query_scalar(sql).bind(t).fetch_one(p).await).ctx("catalog")?;
            if writers > 0 {
                let mut fields: Vec<_> = empty.schema.fields().iter().cloned().collect();
                let copied = copied(store, catalog, t, &mut vec![t]).await?;
                let copied: Vec<_> =
                    copied.into_iter().filter(|f| empty.schema.field_with_name(f.name()).is_err()).collect();
                let n = copied.len() + 2;
                let lineage = ["_parent", "_source"].map(|n| Arc::new(Field::new(n, DataType::Utf8, true)));
                fields.splice(empty.data..empty.data, copied.into_iter().chain(lineage));
                (empty.schema, empty.data) = (Arc::new(Schema::new(fields)), empty.data + n);
            }
            return Ok(empty);
        };
        let ((lance, jobs), files, known) = futures::try_join!(
            lance_version(catalog, t, v),
            catalog.files(t, v),
            keep::known(catalog, &recipes)
        )?;
        let then = keep::pending(keep::computed(current, &files), t, pending);
        let ((keeps, declared), recipes) = match head.is_some_and(|h| v < h) && then != recipes {
            true => (keep::known(catalog, &then).await?, then),
            false => (known, recipes),
        };
        let known = (&keeps, &declared);
        Ok(OverlayTable { jobs, ..OverlayTable::new(store, t, Some(lance), files, recipes, known).await? })
    }

    /// Table `t` at Lance version `lance` (`None` before its first commit) with its committed
    /// `files` and current `recipes`, their keeps and declared fields: no catalog, so `_job` is null.
    pub(crate) async fn new(
        store: &Store,
        t: TableId,
        lance: Option<u64>,
        files: Vec<File>,
        current: Vec<record::Recipe>,
        (keeps, declared): Known<'_>,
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
        for (column, keys) in keep::mask(&current, keeps) {
            // The type every run of the column reads as: its runs' types widened together (jobs and
            // batches never change a result's type), else the declared one.
            let runs = files.iter().filter(|f| {
                f.column_name.as_ref() == Some(&column) && f.op_key.is_some_and(|k| keys.contains(&k))
            });
            let mut field: Option<Field> = None;
            for f in runs.filter_map(|f| f.value_type.as_deref()) {
                let next = crate::schema::field_of(&column, Some(f))?;
                field = Some(match field {
                    Some(at) => {
                        let wide = crate::schema::widen(&column, at.data_type(), next.data_type())?;
                        at.with_data_type(wide)
                    }
                    None => next,
                });
            }
            let field = match field {
                Some(f) => f,
                None => crate::schema::field_of(&column, declared.get(&column).map(String::as_str))?,
            };
            fields.push(field.with_nullable(true));
            recipes.push(Recipe { column, keys });
        }
        // A table's own recipe shadows a stored column of its name (a copy's computed source column).
        let mut at = 0;
        fields.retain(|f| {
            at += 1;
            at > data || !recipes.iter().any(|r| &r.column == f.name())
        });
        let data = data - (at - fields.len());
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
        let part = self.fragment(id, columns, rows)?;
        Ok(part.stream().await?.map_err(df_error).boxed())
    }

    /// The partition `read` streams.
    fn fragment(&self, id: FileId, columns: Columns<'_>, rows: Option<Vec<u32>>) -> Result<Part> {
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
        self.part(f.clone(), projection, true, rows).map_err(df_error)
    }

    /// The live rows whose `column` matches `lookup` (see `index::hits`).
    pub(crate) async fn find(&self, column: &str, lookup: Lookup<Vec<ScalarValue>>) -> Result<index::Hits> {
        let Some(ds) = &self.ds else { return Ok(BTreeMap::new()) };
        let ty = self.schema.field_with_name(column)?.data_type();
        index::typed_hits(&self.store, self.t, ds, &self.files, column, ty, lookup).await
    }
}

/// The addresses of the live rows of `t` at its head whose `_id` is one of `ids`, from the
/// fragments' `_id` runs alone: no row is read.
pub async fn id_addrs(store: &Store, catalog: &Catalog, t: TableId, ids: &[&str]) -> Result<Vec<RowAddr>> {
    if catalog.head(t).await?.is_none() {
        return Ok(vec![]);
    }
    let table = OverlayTable::open(store, catalog, t, None, &[]).await?;
    let ids = ids.iter().map(|s| ScalarValue::Utf8(Some(s.to_string()))).collect();
    let found = table.find("_id", Lookup::Values(ids)).await?;
    let addrs =
        |(f, rows): (FileId, Option<Vec<u32>>)| rows.into_iter().flatten().map(move |r| RowAddr::new(f, r));
    Ok(found.into_iter().flat_map(addrs).collect())
}

/// The schema of `tables::fragment_rows`' batches of every column, from the manifest: no row is read.
pub async fn fragment_schema(
    store: &Store,
    t: TableId,
    lance: u64,
    fragment: FileId,
    files: Vec<File>,
    recipes: Vec<record::Recipe>,
    declared: &BTreeMap<String, String>,
) -> Result<SchemaRef> {
    let table = OverlayTable::new(store, t, Some(lance), files, recipes, (PLAIN.0, declared)).await?;
    Ok(table.fragment(fragment, Columns::All, None)?.schema)
}

/// `provider` with each row's address as its last column, `_rowaddr`, and no declared fields.
pub async fn addressed_provider(
    store: &Store,
    t: TableId,
    lance: Option<u64>,
    files: Vec<File>,
    recipes: Vec<record::Recipe>,
) -> Result<Arc<dyn TableProvider>> {
    Ok(Arc::new(OverlayTable::new(store, t, lance, files, recipes, PLAIN).await?.with_addr()))
}

pub(crate) fn df_error(e: DataFusionError) -> Error {
    Error::Failed(format!("scan: {e}"))
}

pub(crate) const ADDR: &str = "_rowaddr";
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
        let parts: Vec<Part> = parts.collect::<DfResult<_>>()?;
        if parts.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let pos = schema.index_of("_pos").ok();
        let ordering = pos.and_then(|i| {
            LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new("_pos", i)))])
        });
        let parts: Vec<Arc<dyn PartitionStream>> = match pos {
            Some(_) => vec![Arc::new(Merged(parts, pos))],
            None => parts.into_iter().map(|p| Arc::new(Merged(vec![p], None)) as _).collect(),
        };
        Ok(Arc::new(StreamingTableExec::try_new(schema, parts, None, ordering, false, limit)?))
    }
}
