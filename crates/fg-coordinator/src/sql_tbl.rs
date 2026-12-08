//! Lazy streaming Value-Edge DataFusion table providers with coalesced `_rowaddr`-aligned
//! cell overlays and hoisted deletion filtering.

use crate::{
    catalog::Catalog,
    scan::{attach_addr, deleted, fragment_schema},
    tables::{CALLS, ERRORS, LOGS, read_cell_run, read_fragment},
};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use df::{
    arrow::compute::{concat, concat_batches, filter_record_batch, take as arrow_take},
    catalog::{TableProvider, streaming::StreamingTable},
    common::TableReference,
    error::DataFusionError,
    physical_plan::{stream::RecordBatchStreamAdapter, streaming::PartitionStream},
    prelude::SessionContext,
};
use fg_model::{
    Error, Result,
    ids::{FileId, Key, RowAddr, TableId},
    record::{File, Recipe},
};
use fg_store::{ext_parquet, objstore::Store};
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion as df;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub(crate) async fn table_schema_with(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    v: u64,
    pending_cols: &[(String, Key)],
) -> Result<SchemaRef> {
    let mut fields: Vec<Field> = fragment_schema(store, catalog, t)
        .await?
        .map(|s| s.fields().iter().map(|f| (**f).clone()).collect())
        .unwrap_or_default();
    for (n, dt, nu) in [("_rowaddr", DataType::UInt64, false), ("_job", DataType::Utf8, true)] {
        if !fields.iter().any(|f| f.name() == n) {
            fields.push(Field::new(n, dt, nu));
        }
    }
    let recipes = catalog.recipes(t).await?;
    if !recipes.is_empty() {
        for cf in catalog.files(t, v).await?.iter().filter(|f| f.id != f.fragment && f.retired.is_none()) {
            let Some(col) = cf.column_name.as_deref() else { continue };
            let stale = recipes
                .iter()
                .rev()
                .find(|r| r.column_name == col)
                .is_some_and(|r| Some(r.op_key) != cf.op_key);
            if !stale
                && !fields.iter().any(|f| f.name() == col)
                && let Some(Ok(f)) =
                    cf.value_type.as_deref().map(|vt| fg_store::schema::field_of(col, Some(vt)))
            {
                fields.push(f);
            }
        }
    }
    for (col, op_key) in pending_cols
        .iter()
        .map(|(c, k)| (c.as_str(), *k))
        .chain(recipes.iter().rev().map(|r| (r.column_name.as_str(), r.op_key)))
    {
        if fields.iter().any(|f| f.name() == col) {
            continue;
        }
        let field = match catalog.op(op_key).await.ok().flatten().and_then(|o| o.returns) {
            Some(ret) => fg_store::schema::field_of(col, Some(ret.as_str()))
                .unwrap_or_else(|_| Field::new(col, DataType::Null, true)),
            None => Field::new(col, DataType::Null, true),
        };
        fields.push(field);
    }
    Ok(Arc::new(Schema::new(fields)))
}

#[derive(Debug)]
pub(crate) struct BatchStream(pub(crate) SchemaRef, pub(crate) Vec<RecordBatch>);

impl PartitionStream for BatchStream {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }
    fn execute(&self, _: Arc<df::execution::TaskContext>) -> df::execution::SendableRecordBatchStream {
        let it = self.1.clone().into_iter().map(Ok);
        Box::pin(RecordBatchStreamAdapter::new(self.0.clone(), futures::stream::iter(it)))
    }
}

struct LazyVeStream {
    store: Store,
    catalog: Catalog,
    table: TableId,
    version: u64,
    pending_cols: Vec<(String, Key)>,
    schema: SchemaRef,
}

impl std::fmt::Debug for LazyVeStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LazyVeStream").field("table", &self.table).field("v", &self.version).finish()
    }
}

type DelFn = Arc<dyn Fn(RowAddr) -> bool + Send + Sync>;

struct StreamState {
    store: Store,
    table: TableId,
    frags: std::vec::IntoIter<File>,
    files: Arc<Vec<File>>,
    recipes: Arc<Vec<Recipe>>,
    pending_cols: Arc<Vec<(String, Key)>>,
    schema: SchemaRef,
    del: DelFn,
    jobs: Arc<HashMap<u64, String>>,
}

impl PartitionStream for LazyVeStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<df::execution::TaskContext>) -> df::execution::SendableRecordBatchStream {
        let (store, catalog, t, v, pending_cols, schema) = (
            self.store.clone(),
            self.catalog.clone(),
            self.table,
            self.version,
            self.pending_cols.clone(),
            self.schema.clone(),
        );
        let init = async move {
            let files = catalog.files(t, v).await.map_err(|e| DataFusionError::External(e.into()))?;
            let recipes = catalog.recipes(t).await.map_err(|e| DataFusionError::External(e.into()))?;
            let frags: Vec<File> =
                files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).cloned().collect();
            let fids: BTreeSet<FileId> = frags.iter().map(|f| f.id).collect();
            let del_fn =
                deleted(&store, &catalog, t, &fids).await.map_err(|e| DataFusionError::External(e.into()))?;
            let jobs: HashMap<u64, String> = catalog
                .versions(t)
                .await
                .map_err(|e| DataFusionError::External(e.into()))?
                .into_iter()
                .filter_map(|ver| Some((ver.version, ver.job?.to_string())))
                .collect();
            let state = StreamState {
                store,
                table: t,
                frags: frags.into_iter(),
                files: Arc::new(files),
                recipes: Arc::new(recipes),
                pending_cols: Arc::new(pending_cols),
                schema,
                del: Arc::new(del_fn),
                jobs: Arc::new(jobs),
            };
            Ok::<_, DataFusionError>(
                futures::stream::unfold(state, |mut st| async move {
                    loop {
                        let f = st.frags.next()?;
                        match load_fragment_batch(&st, &f).await {
                            Ok(Some(b)) => return Some((Ok(b), st)),
                            Ok(None) => continue,
                            Err(e) => return Some((Err(DataFusionError::External(e.into())), st)),
                        }
                    }
                })
                .fuse(),
            )
        };
        let s = futures::stream::once(init).try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), s))
    }
}

async fn load_fragment_batch(st: &StreamState, f: &File) -> Result<Option<RecordBatch>> {
    let mut b = if let Some(meta) = ext_parquet::parse_ext(f) {
        let sc = ext_parquet::table_schema(&meta)?;
        let proj: Vec<String> = sc.fields().iter().map(|x| x.name().clone()).collect();
        let bs: Vec<RecordBatch> = ext_parquet::stream_shard(meta, f.id, proj, None)
            .await?
            .map(|r| r.map_err(|e| Error::Failed(e.to_string())))
            .try_collect()
            .await?;
        if bs.is_empty() {
            return Ok(None);
        }
        attach_addr(concat_batches(&bs[0].schema(), &bs)?, f.id)?
    } else {
        attach_addr(read_fragment(&st.store, st.table, f.id).await?, f.id)?
    };
    let addrs_pre = b.column_by_name("_rowaddr").and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
    let keep: Vec<bool> = (0..b.num_rows())
        .map(|i| {
            let off = addrs_pre.map_or(i as u32, |a| a.value(i) as u32);
            !(st.del)(RowAddr::new(f.id, off))
        })
        .collect();
    if !keep.iter().all(|&k| k) {
        b = filter_record_batch(&b, &BooleanArray::from(keep))?;
    }
    if b.num_rows() == 0 {
        return Ok(None);
    }
    b = apply_overlays(&st.store, f.id, b, &st.files, &st.recipes, &st.pending_cols).await?;
    let job = st.jobs.get(&f.version).map(String::as_str);
    let cols: Vec<ArrayRef> = st
        .schema
        .fields()
        .iter()
        .map(|field| match b.column_by_name(field.name()) {
            Some(c) if c.data_type() == field.data_type() => Ok(c.clone()),
            Some(c) => fg_store::schema::cast(field.name(), c.as_ref(), field.data_type()),
            None if field.name() == "_job" => {
                Ok(Arc::new(arrow_array::StringArray::from(vec![job; b.num_rows()])) as ArrayRef)
            }
            None => Ok(arrow_array::new_null_array(field.data_type(), b.num_rows())),
        })
        .collect::<Result<_>>()?;
    Ok(Some(RecordBatch::try_new(st.schema.clone(), cols)?))
}

async fn apply_overlays(
    store: &Store,
    fid: FileId,
    mut b: RecordBatch,
    files: &[File],
    recipes: &[Recipe],
    pending_cols: &[(String, Key)],
) -> Result<RecordBatch> {
    let mut by_col: BTreeMap<&str, Vec<&File>> = BTreeMap::new();
    for cf in files.iter().filter(|c| c.fragment == fid && c.id != c.fragment && c.retired.is_none()) {
        let Some(col) = cf.column_name.as_deref() else { continue };
        let want = pending_cols
            .iter()
            .find(|(c, _)| c == col)
            .map(|(_, k)| *k)
            .or_else(|| recipes.iter().rev().find(|r| r.column_name == col).map(|r| r.op_key));
        if want.is_some_and(|k| Some(k) != cf.op_key) {
            continue;
        }
        by_col.entry(col).or_default().push(cf);
    }
    if by_col.is_empty() {
        return Ok(b);
    }
    let addrs: Vec<u32> =
        match b.column_by_name("_rowaddr").and_then(|c| c.as_any().downcast_ref::<UInt64Array>()) {
            Some(a) => (0..a.len()).map(|i| a.value(i) as u32).collect(),
            None => (0..b.num_rows() as u32).collect(),
        };
    let mut fs: Vec<_> = b.schema().fields().iter().cloned().collect();
    let mut cs = b.columns().to_vec();
    for (col, mut cfiles) in by_col {
        cfiles.sort_by_key(|f| f.id);
        let (mut offsets, mut meta, mut vals, mut base) = (HashMap::new(), HashMap::new(), Vec::new(), 0u32);
        for cf in cfiles {
            let Ok(run) = read_cell_run(store, cf).await else { continue };
            for (i, &o) in run.offsets.iter().enumerate() {
                offsets.insert(o, base + i as u32);
            }
            base += run.values.len() as u32;
            meta.extend(run.value_meta);
            vals.push(run.values);
        }
        if vals.is_empty() {
            continue;
        }
        let values = if vals.len() == 1 {
            vals.pop().unwrap()
        } else {
            let dt = vals.iter().find(|a| *a.data_type() != DataType::Null).map(|a| a.data_type().clone());
            let norm: Vec<ArrayRef> = match dt {
                Some(t) => vals
                    .into_iter()
                    .map(|a| {
                        if *a.data_type() == DataType::Null {
                            arrow_array::new_null_array(&t, a.len())
                        } else {
                            a
                        }
                    })
                    .collect(),
                None => vals,
            };
            concat(&norm.iter().map(ArrayRef::as_ref).collect::<Vec<_>>())?
        };
        let idx: Vec<Option<u32>> = addrs.iter().map(|o| offsets.get(o).copied()).collect();
        let arr = arrow_take(&values, &UInt32Array::from(idx), None)?;
        let field = Arc::new(Field::new(col, arr.data_type().clone(), true).with_metadata(meta));
        match fs.iter().position(|f| f.name() == col) {
            Some(i) => (fs[i] = field, cs[i] = arr),
            None => (fs.push(field), cs.push(arr)),
        };
    }
    b = RecordBatch::try_new(Arc::new(Schema::new(fs)), cs)?;
    Ok(b)
}

pub(crate) fn table_provider_with_schema(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    v: u64,
    pending_cols: &[(String, Key)],
    schema: SchemaRef,
) -> Result<Arc<dyn TableProvider>> {
    let st: Arc<dyn PartitionStream> = Arc::new(LazyVeStream {
        store: store.clone(),
        catalog: catalog.clone(),
        table: t,
        version: v,
        pending_cols: pending_cols.to_vec(),
        schema: schema.clone(),
    });
    Ok(Arc::new(StreamingTable::try_new(schema, vec![st]).map_err(|e| Error::Failed(e.to_string()))?))
}

pub(crate) fn empty_provider() -> Result<Arc<dyn TableProvider>> {
    let sc = Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8, false)]));
    let st: Arc<dyn PartitionStream> =
        Arc::new(BatchStream(sc.clone(), vec![RecordBatch::new_empty(sc.clone())]));
    Ok(Arc::new(StreamingTable::try_new(sc, vec![st]).map_err(|e| Error::Failed(e.to_string()))?))
}

pub(crate) async fn table_provider(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    v: u64,
    pending_cols: &[(String, Key)],
) -> Result<Arc<dyn TableProvider>> {
    let schema = table_schema_with(store, catalog, t, v, pending_cols).await?;
    table_provider_with_schema(store, catalog, t, v, pending_cols, schema)
}

pub(crate) use crate::tables::parse_schema;

pub(crate) async fn register_system_datasets(
    ctx: &SessionContext,
    store: &Store,
    catalog: &Catalog,
) -> Result<()> {
    let specs = [
        (
            ERRORS,
            "job utf8?, op utf8?, call utf8?, attempts u32?, error_type utf8?, message utf8?, traceback utf8?, time ts?, _id utf8?, _pos pos?",
        ),
        (
            CALLS,
            "id utf8?, job utf8?, op utf8?, op_key utf8?, call_key utf8?, partition u32?, worker utf8?, attempt u32?, started ts?, finished ts?, status utf8?, rows_in u64?, rows_out u64?, rows_cached u64?, cursor utf8?, gpu_seconds f64?, wait_s f64?, blob_s f64?, worker_s f64?, transfer_s f64?, bytes_in u64?, bytes_out u64?, peak_ram_bytes u64?, peak_vram_bytes u64?, args utf8?, _id utf8?, _pos pos?",
        ),
        (
            LOGS,
            "job utf8?, op utf8?, worker utf8?, process utf8?, time ts?, stream utf8?, line utf8?, _id utf8?, _pos pos?",
        ),
    ];
    for (full, cols) in specs {
        let (short, canon) = (full.trim_start_matches("fg."), parse_schema(cols));
        let head = match catalog.table_id(full).await? {
            Some(t) => catalog.head(t).await?.map(|v| (t, v)),
            None => None,
        };
        let p: Arc<dyn TableProvider> = match head {
            None => {
                let st: Arc<dyn PartitionStream> =
                    Arc::new(BatchStream(canon.clone(), vec![RecordBatch::new_empty(canon.clone())]));
                Arc::new(StreamingTable::try_new(canon, vec![st]).map_err(|e| Error::Failed(e.to_string()))?)
            }
            Some((t, v)) => {
                let stored = table_schema_with(store, catalog, t, v, &[]).await?;
                let by_name: BTreeMap<_, _> =
                    stored.fields().iter().map(|f| (f.name().as_str(), f.as_ref())).collect();
                let mut fields: Vec<Field> = canon
                    .fields()
                    .iter()
                    .map(|cf| match by_name.get(cf.name().as_str()) {
                        Some(sf) => (*sf).clone().with_nullable(sf.is_nullable() || cf.is_nullable()),
                        None => (**cf).clone(),
                    })
                    .collect();
                for sf in stored.fields() {
                    if !fields.iter().any(|f| f.name() == sf.name()) {
                        fields.push((**sf).clone().with_nullable(true));
                    }
                }
                table_provider_with_schema(store, catalog, t, v, &[], Arc::new(Schema::new(fields)))?
            }
        };
        ctx.register_table(TableReference::partial("fg", short), p)
            .map_err(|e| Error::Failed(e.to_string()))?;
    }
    Ok(())
}
