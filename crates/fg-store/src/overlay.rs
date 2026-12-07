//! TableProvider for SQL, `scan`, and `get`: overlays computed cell runs on fragments, with index pushdown.

use crate::Ctx;
use crate::catalog::{Catalog, on};
use crate::index::{self, Lookup};
use crate::keep;
use crate::objstore::Store;
use crate::overlaid::{Merged, Part};
use crate::tables::{Jobs, lance_version};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, expressions::Column};
use datafusion::physical_plan::{
    ExecutionPlan, empty::EmptyExec, streaming::PartitionStream, streaming::StreamingTableExec,
};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{self, File};
use fg_model::{Error, Result};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::Dataset;
use lance::deps::datafusion;
use lance::table::format::Fragment;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) struct Recipe {
    pub(crate) column: String,
    pub(crate) keys: Vec<Key>,
}

pub(crate) type Known<'a> = (&'a BTreeMap<Key, Vec<Key>>, &'a BTreeMap<String, String>);
pub(crate) const PLAIN: Known<'static> = (&BTreeMap::new(), &BTreeMap::new());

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
    ds: Option<Arc<Dataset>>,
    schema: SchemaRef,
    data: usize,
    recipes: Vec<Recipe>,
    files: Arc<Vec<File>>,
    jobs: Jobs,
}

fn copied<'a>(
    store: &'a Store,
    catalog: &'a Catalog,
    t: TableId,
    seen: &'a mut Vec<TableId>,
) -> futures::future::BoxFuture<'a, Result<Vec<FieldRef>>> {
    Box::pin(async move {
        let sql = "SELECT name FROM writers WHERE table_id = $1 AND dropped IS NULL AND column_name IS NULL";
        let names: Vec<String> =
            on!(catalog, p => sqlx::query_scalar(sql).bind(t).fetch_all(p).await).ctx(&catalog.name)?;
        let tables = catalog.tables().await?;
        let mut out: Vec<FieldRef> = vec![];
        for source in tables.iter().filter(|x| names.contains(&x.name)).map(|x| x.id) {
            if seen.contains(&source) {
                continue;
            }
            seen.push(source);
            let fields = match catalog.head(source).await? {
                Some(_) => {
                    OverlayTable::open(store, catalog, source, None, &[]).await?.schema.fields().to_vec()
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
            let sql = "SELECT count(*) FROM writers WHERE table_id = $1 AND dropped IS NULL";
            let writers: i64 =
                on!(catalog, p => sqlx::query_scalar(sql).bind(t).fetch_one(p).await).ctx(&catalog.name)?;
            if writers > 0 {
                let mut fields = empty.schema.fields().to_vec();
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
        let (files, known) = futures::try_join!(catalog.files(t, v), keep::known(catalog, &recipes))?;
        let (lance, jobs) = lance_version(catalog, t, v, &files).await?;
        let then = keep::pending(keep::computed(current, &files), t, pending);
        let ((keeps, declared), recipes) = match head.is_some_and(|h| v < h) && then != recipes {
            true => (keep::known(catalog, &then).await?, then),
            false => (known, recipes),
        };
        let table = OverlayTable::new(store, t, Some(lance), files, recipes, (&keeps, &declared)).await?;
        Ok(OverlayTable { jobs, ..table })
    }

    pub(crate) async fn new(
        store: &Store,
        t: TableId,
        lance: Option<u64>,
        files: Vec<File>,
        current: Vec<record::Recipe>,
        (keeps, declared): Known<'_>,
    ) -> Result<OverlayTable> {
        let first_ext = files
            .iter()
            .filter(|f| f.id == f.fragment && f.retired.is_none())
            .find_map(crate::ext_parquet::parse_ext);
        let ds = match (lance, first_ext.is_some()) {
            (Some(v), false) => {
                let frags: Vec<_> = files
                    .iter()
                    .filter(|f| f.id == f.fragment && f.retired.is_none() && f.tail_end > f.tail_start)
                    .collect();
                let prefetch = async {
                    if store.cached_manifest(t, v).is_none() && !frags.is_empty() && frags.len() <= 4 {
                        let runs = frags.iter().map(|f| crate::keymap::Run {
                            path: crate::tables::file_path(store, t, &format!("f{}", f.id.0)),
                            tail: f.tail_start..f.tail_end,
                        });
                        let _ = futures::future::join_all(runs.map(|r| async move {
                            crate::keymap::footer::<fg_model::formats::Row>(store, &r, 64 << 10).await
                        }))
                        .await;
                    }
                };
                let (ds, ()) = futures::join!(store.dataset(t, v), prefetch);
                Some(Arc::new(ds?))
            }
            _ => None,
        };
        let mut fields: Vec<Field> = match (&ds, &first_ext) {
            (Some(ds), _) => Schema::from(ds.schema()).fields.iter().map(|f| f.as_ref().clone()).collect(),
            (None, Some(ext)) => {
                crate::ext_parquet::table_schema(ext)?.fields.iter().map(|f| f.as_ref().clone()).collect()
            }
            (None, None) => vec![
                Field::new("_id", DataType::Utf8, true),
                Field::new("_pos", fg_model::ids::pos_type(), true),
            ],
        };
        let data = fields.len();
        let mut recipes = vec![];
        for (column, keys) in keep::mask(&current, keeps) {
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

    pub(crate) fn with_addr(mut self) -> Self {
        let mut fields = self.schema.fields().to_vec();
        fields.push(Arc::new(Field::new(ADDR, DataType::UInt64, false)));
        self.schema = Arc::new(Schema::new(fields));
        self
    }

    fn make_part(
        &self,
        fragment: Option<Fragment>,
        frag_id: FileId,
        ext: Option<crate::ext_parquet::ExtMeta>,
        projection: Vec<usize>,
        addr: bool,
        rows: Option<Vec<u32>>,
    ) -> DfResult<Part> {
        let mut fields = self.schema.project(&projection)?.fields().to_vec();
        if addr {
            fields.push(Arc::new(Field::new(ADDR, DataType::UInt64, false)));
        }
        let file = self.files.iter().find(|x| x.id == frag_id && x.fragment == frag_id);
        let job = file.and_then(|x| self.jobs.get(&x.version)).map(|j| j.to_string());
        Ok(Part {
            store: self.store.clone(),
            ds: if ext.is_some() { None } else { self.ds.clone() },
            fragment,
            frag_id,
            ext,
            files: self.files.clone(),
            data: self.data,
            recipes: self.recipes.clone(),
            job,
            projection,
            schema: Arc::new(Schema::new(fields)),
            addr,
            rows,
        })
    }

    fn part(
        &self,
        f: Fragment,
        projection: Vec<usize>,
        addr: bool,
        rows: Option<Vec<u32>>,
    ) -> DfResult<Part> {
        let id = FileId(f.id);
        self.make_part(Some(f), id, None, projection, addr, rows)
    }

    fn ext_part(
        &self,
        file: &File,
        ext: crate::ext_parquet::ExtMeta,
        projection: Vec<usize>,
        addr: bool,
        rows: Option<Vec<u32>>,
    ) -> DfResult<Part> {
        self.make_part(None, file.id, Some(ext), projection, addr, rows)
    }

    pub(crate) fn present(&self, want: &BTreeSet<String>) -> Vec<String> {
        self.schema.fields().iter().map(|f| f.name()).filter(|n| want.contains(*n)).cloned().collect()
    }

    pub(crate) async fn read(
        &self,
        id: FileId,
        columns: Columns<'_>,
        rows: Option<Vec<u32>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        Ok(self.fragment(id, columns, rows)?.stream().await?.map_err(df_error).boxed())
    }

    fn fragment(&self, id: FileId, columns: Columns<'_>, rows: Option<Vec<u32>>) -> Result<Part> {
        let projection = match columns {
            Columns::Data => (0..self.data).collect(),
            Columns::All => (0..self.data + self.recipes.len()).collect(),
            Columns::Named(names) => names
                .iter()
                .filter(|n| *n != ADDR)
                .map(|n| self.schema.index_of(n).map_err(|_| Error::NotFound(format!("column {n}"))))
                .collect::<Result<_>>()?,
        };
        if self.ds.is_none()
            && let Some(file) =
                self.files.iter().find(|f| f.id == id && f.fragment == id && f.retired.is_none())
            && let Some(ext) = crate::ext_parquet::parse_ext(file)
        {
            return self.ext_part(file, ext, projection, true, rows).map_err(df_error);
        }
        let ds = self.ds.as_ref().ok_or_else(|| Error::NotFound(format!("table {}", self.t.0)))?;
        let f = ds
            .fragments()
            .iter()
            .find(|f| f.id == id.0)
            .ok_or_else(|| Error::NotFound(format!("fragment {} of table {}", id.0, self.t.0)))?;
        self.part(f.clone(), projection, true, rows).map_err(df_error)
    }

    pub(crate) async fn find(&self, column: &str, lookup: Lookup<Vec<ScalarValue>>) -> Result<index::Hits> {
        let Some(ds) = &self.ds else { return Ok(BTreeMap::new()) };
        let ty = self.schema.field_with_name(column)?.data_type();
        index::typed_hits(&self.store, self.t, ds, &self.files, column, ty, lookup).await
    }
}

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
        let at = self.data + self.recipes.len() + 1;
        let columns: Vec<usize> = projection.iter().copied().filter(|i| *i != at).collect();
        let addr = columns.len() < projection.len();
        if addr && projection.last() != Some(&at) {
            return Err(DataFusionError::Plan(format!("{ADDR} must be projected last")));
        }
        let mut rows: Option<index::Hits> = None;
        for (col, vals) in
            filters.iter().filter_map(index::lookup_of).filter(|(c, _)| index::indexed(&self.files, c))
        {
            let found = self.find(&col, vals).await.map_err(|e| DataFusionError::External(Box::new(e)))?;
            rows = Some(rows.map(|had| index::both(had, &found)).unwrap_or(found));
        }
        let parts: Vec<Part> = if self.ds.is_some() {
            let fragments = self.ds.as_ref().map(|ds| ds.fragments().to_vec()).unwrap_or_default();
            fragments
                .into_iter()
                .filter_map(|f| match &rows {
                    None => Some(self.part(f, columns.clone(), addr, None)),
                    Some(rows) => {
                        rows.get(&FileId(f.id)).map(|r| self.part(f, columns.clone(), addr, r.clone()))
                    }
                })
                .collect::<DfResult<_>>()?
        } else {
            self.files
                .iter()
                .filter(|f| f.id == f.fragment && f.retired.is_none())
                .filter_map(|f| {
                    let ext = crate::ext_parquet::parse_ext(f)?;
                    match &rows {
                        None => Some(self.ext_part(f, ext, columns.clone(), addr, None)),
                        Some(rows) => {
                            rows.get(&f.id).map(|r| self.ext_part(f, ext, columns.clone(), addr, r.clone()))
                        }
                    }
                })
                .collect::<DfResult<_>>()?
        };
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
