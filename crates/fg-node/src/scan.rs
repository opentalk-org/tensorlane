//! Value-Edge `FragmentReader`, multi-cellrun overlay, `ext_parquet` overlay, and streaming DataFusion provider.

#[path = "log.rs"]
mod log;

pub(crate) use log::*;

use crate::storage::{group_key, one_batch, read_cell_run};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use df::arrow::compute::{filter_record_batch, take as arrow_take};
use df::catalog::{TableProvider, streaming::StreamingTable};
use df::error::DataFusionError;
use df::physical_plan::{stream::RecordBatchStreamAdapter, streaming::PartitionStream};
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::{File, Recipe};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use fg_store::{ext_parquet, store};
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use lance::deps::datafusion as df;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

pub(crate) async fn fragment_file(store: &Store, table: TableId, file: FileId) -> Result<RecordBatch> {
    one_batch(store::read_group(store, group_key(table, file)).await?)
}

pub(super) fn attach_addr(b: RecordBatch, fid: FileId) -> Result<RecordBatch> {
    if b.column_by_name("_rowaddr").is_some() {
        return Ok(b);
    }
    let addrs: Vec<u64> = (0..b.num_rows()).map(|i| u64::from(RowAddr::new(fid, i as u32))).collect();
    let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("_rowaddr", DataType::UInt64, false)));
    let mut cols = b.columns().to_vec();
    cols.push(Arc::new(UInt64Array::from(addrs)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

struct CellOverlay {
    col: String,
    values: ArrayRef,
    offsets: HashMap<u32, u32>,
    meta: HashMap<String, String>,
}

fn apply_overlays(
    mut batch: RecordBatch,
    overlays: &[CellOverlay],
    cols: Option<&BTreeSet<String>>,
) -> Result<RecordBatch> {
    if !overlays.is_empty() {
        let addrs = batch.column_by_name("_rowaddr").and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
        let n = batch.num_rows();
        let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
        let mut arrays = batch.columns().to_vec();
        for ov in overlays {
            let idx: UInt32Array = (0..n)
                .map(|i| ov.offsets.get(&addrs.map_or(i as u32, |a| a.value(i) as u32)).copied())
                .collect();
            let arr = arrow_take(&ov.values, &idx, None)?;
            let field =
                Arc::new(Field::new(&ov.col, arr.data_type().clone(), true).with_metadata(ov.meta.clone()));
            match fields.iter().position(|f| f.name() == &ov.col) {
                Some(i) => (fields[i] = field, arrays[i] = arr),
                None => (fields.push(field), arrays.push(arr)),
            };
        }
        batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
    }
    if let Some(req) = cols {
        let idxs: Vec<usize> = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == "_rowaddr" || req.contains(f.name()))
            .map(|(i, _)| i)
            .collect();
        batch = batch.project(&idxs)?;
    }
    Ok(batch)
}

#[derive(Debug)]
pub(crate) struct FragmentReader {
    store: Store,
    table: TableId,
    v: u64,
    files: Vec<File>,
    recipes: Vec<Recipe>,
}

impl FragmentReader {
    pub(crate) async fn open(
        store: &Store,
        table: TableId,
        v: u64,
        files: Vec<File>,
        (recipes, _keeps): (Vec<Recipe>, &BTreeMap<Key, Vec<Key>>),
    ) -> Result<Self> {
        Ok(Self { store: store.clone(), table, v, files, recipes })
    }

    async fn load_overlays(&self, fid: FileId, cols: Option<&BTreeSet<String>>) -> Result<Vec<CellOverlay>> {
        let mut by_col: BTreeMap<&str, Vec<&File>> = BTreeMap::new();
        for cf in self.files.iter().filter(|f| f.fragment == fid && f.id != f.fragment && f.retired.is_none())
        {
            let Some(col) = cf.column_name.as_deref() else { continue };
            if cols.is_some_and(|c| !c.contains(col)) {
                continue;
            }
            if self
                .recipes
                .iter()
                .rev()
                .find(|r| r.column_name == col)
                .is_some_and(|r| Some(r.op_key) != cf.op_key)
            {
                continue;
            }
            by_col.entry(col).or_default().push(cf);
        }
        let mut out = Vec::with_capacity(by_col.len());
        for (col, mut cfiles) in by_col {
            cfiles.sort_by_key(|f| f.id);
            let (mut offsets, mut meta, mut vals, mut base) =
                (HashMap::new(), HashMap::new(), Vec::new(), 0u32);
            for cf in cfiles {
                let run = read_cell_run(&self.store, cf).await?;
                for (i, &o) in run.offsets.iter().enumerate() {
                    offsets.insert(o, base + i as u32);
                }
                base += run.values.len() as u32;
                meta.extend(run.value_meta);
                vals.push(run.values);
            }
            let values = crate::storage::concat_widened(&vals)?;
            out.push(CellOverlay { col: col.to_owned(), values, offsets, meta });
        }
        Ok(out)
    }

    pub(crate) async fn read(
        &self,
        fid: FileId,
        cols: Option<&BTreeSet<String>>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let overlays = self.load_overlays(fid, cols).await?;
        if let Some(meta) = self.files.iter().find(|f| f.id == fid).and_then(ext_parquet::parse_ext) {
            let sc = ext_parquet::table_schema(&meta)?;
            let proj: Vec<String> = match cols {
                Some(c) => sc.fields().iter().map(|f| f.name().clone()).filter(|n| c.contains(n)).collect(),
                None => sc.fields().iter().map(|f| f.name().clone()).collect(),
            };
            let s = ext_parquet::stream_shard(meta, fid, proj, None).await?;
            let (overlays, cols_owned) = (Arc::new(overlays), cols.cloned());
            return Ok(s
                .map(move |r| {
                    let b = r.map_err(|e| Error::Failed(e.to_string()))?;
                    apply_overlays(b, &overlays, cols_owned.as_ref())
                })
                .boxed());
        }
        let g = group_key(self.table, fid);
        let raw = match cols {
            Some(req) => {
                let base: Vec<&str> = req
                    .iter()
                    .map(String::as_str)
                    .filter(|c| *c != "_rowaddr" && !overlays.iter().any(|o| o.col == *c))
                    .collect();
                if !base.is_empty() {
                    match store::read_group_projected(&self.store, g, &base).await {
                        Ok(bs) => one_batch(bs)?,
                        Err(_) => fragment_file(&self.store, self.table, fid).await?,
                    }
                } else {
                    fragment_file(&self.store, self.table, fid).await?
                }
            }
            None => fragment_file(&self.store, self.table, fid).await?,
        };
        let mut batch = apply_overlays(attach_addr(raw, fid)?, &overlays, cols)?;
        let missing: Vec<&str> = self
            .recipes
            .iter()
            .map(|r| r.column_name.as_str())
            .filter(|c| cols.is_none_or(|req| req.contains(*c)) && batch.column_by_name(c).is_none())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !missing.is_empty() {
            let n = batch.num_rows();
            let mut fs: Vec<_> = batch.schema().fields().iter().cloned().collect();
            let mut cs = batch.columns().to_vec();
            for col in missing {
                fs.push(Arc::new(Field::new(col, DataType::Null, true)));
                cs.push(arrow_array::new_null_array(&DataType::Null, n));
            }
            batch = RecordBatch::try_new(Arc::new(Schema::new(fs)), cs)?;
        }
        let dels = log::fragment_deletes(&self.store, self.table, self.v, fid).await?;
        if !dels.is_empty() && batch.num_rows() > 0 {
            let mask: Vec<bool> =
                (0..batch.num_rows() as u32).map(|i| dels.binary_search(&i).is_err()).collect();
            batch = filter_record_batch(&batch, &BooleanArray::from(mask))?;
        }
        Ok(futures::stream::once(async move { Ok(batch) }).boxed())
    }

    pub(crate) async fn take_fragment(
        &self,
        fid: FileId,
        offsets: &[u32],
        cols: Option<&BTreeSet<String>>,
    ) -> Result<Vec<RecordBatch>> {
        if offsets.is_empty() {
            return Ok(vec![]);
        }
        let overlays = self.load_overlays(fid, cols).await?;
        let g = group_key(self.table, fid);
        let base: Vec<&str> = match cols {
            Some(req) => req
                .iter()
                .map(String::as_str)
                .filter(|c| *c != "_rowaddr" && !overlays.iter().any(|o| o.col == *c))
                .collect(),
            None => vec![],
        };
        let raw = match store::take_group_rows(&self.store, g, offsets, &base).await {
            Ok(b) => b,
            Err(_) => store::take_group_rows(&self.store, g, offsets, &[]).await?,
        };
        let mut fields: Vec<_> = raw.schema().fields().iter().cloned().collect();
        let mut cs = raw.columns().to_vec();
        if raw.column_by_name("_rowaddr").is_none() {
            let addrs: Vec<u64> = offsets.iter().map(|&o| u64::from(RowAddr::new(fid, o))).collect();
            fields.push(Arc::new(Field::new("_rowaddr", DataType::UInt64, false)));
            cs.push(Arc::new(UInt64Array::from(addrs)));
        }
        let mut batch =
            apply_overlays(RecordBatch::try_new(Arc::new(Schema::new(fields)), cs)?, &overlays, cols)?;
        let missing: Vec<&str> = self
            .recipes
            .iter()
            .map(|r| r.column_name.as_str())
            .filter(|c| cols.is_none_or(|req| req.contains(*c)) && batch.column_by_name(c).is_none())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if !missing.is_empty() {
            let n = batch.num_rows();
            let mut fs: Vec<_> = batch.schema().fields().iter().cloned().collect();
            let mut cs = batch.columns().to_vec();
            for col in missing {
                fs.push(Arc::new(Field::new(col, DataType::Null, true)));
                cs.push(arrow_array::new_null_array(&DataType::Null, n));
            }
            batch = RecordBatch::try_new(Arc::new(Schema::new(fs)), cs)?;
        }
        Ok(vec![batch])
    }
}

pub(crate) async fn fragment_rows(
    store: &Store,
    table: TableId,
    v: u64,
    f: FileId,
    files: Vec<File>,
    (recipes, keeps): (Vec<Recipe>, &BTreeMap<Key, Vec<Key>>),
    cols: Option<&[String]>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let rdr = FragmentReader::open(store, table, v, files, (recipes, keeps)).await?;
    let set: Option<BTreeSet<String>> = cols.map(|c| c.iter().cloned().collect());
    rdr.read(f, set.as_ref()).await
}

pub(crate) async fn accepted(
    store: &Store,
    (table, fid, _size): (TableId, FileId, u64),
    (_v, files, recipes): (Option<u64>, Vec<File>, Vec<Recipe>),
    cols: &[String],
) -> Result<RecordBatch> {
    let s = fragment_rows(store, table, 0, fid, files, (recipes, &BTreeMap::new()), Some(cols)).await?;
    one_batch(s.try_collect().await?)
}

#[derive(Debug)]
struct LazyTableStream {
    schema: SchemaRef,
    reader: Arc<FragmentReader>,
    frags: Vec<FileId>,
}

fn align_batch(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema() == *schema {
        return Ok(batch);
    }
    let n = batch.num_rows();
    let cols: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .map(|f| match batch.column_by_name(f.name()) {
            Some(c) if c.data_type() == f.data_type() => Ok(c.clone()),
            Some(c) if *c.data_type() == DataType::Null => Ok(arrow_array::new_null_array(f.data_type(), n)),
            Some(c) => Ok(df::arrow::compute::cast(c.as_ref(), f.data_type())?),
            None => Ok(arrow_array::new_null_array(f.data_type(), n)),
        })
        .collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

fn merge_fields(fields: &mut Vec<Arc<Field>>, schema: &Schema) {
    for f in schema.fields() {
        match fields.iter().position(|x| x.name() == f.name()) {
            Some(i) if *fields[i].data_type() == DataType::Null && *f.data_type() != DataType::Null => {
                fields[i] = Arc::new(f.as_ref().clone().with_nullable(true));
            }
            Some(i) if !fields[i].is_nullable() && f.is_nullable() => {
                fields[i] = Arc::new(fields[i].as_ref().clone().with_nullable(true));
            }
            Some(_) => {}
            None => fields.push(Arc::new(f.as_ref().clone().with_nullable(true))),
        }
    }
}

impl PartitionStream for LazyTableStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, _: Arc<df::execution::TaskContext>) -> df::execution::SendableRecordBatchStream {
        let (reader, frags, schema) = (self.reader.clone(), self.frags.clone(), self.schema.clone());
        let s = futures::stream::iter(frags)
            .then(move |fid| {
                let (reader, schema) = (reader.clone(), schema.clone());
                async move {
                    match reader.read(fid, None).await {
                        Ok(st) => st
                            .map(move |r| {
                                r.and_then(|b| align_batch(b, &schema))
                                    .map_err(|e| DataFusionError::External(Box::new(e)))
                            })
                            .boxed(),
                        Err(e) => {
                            futures::stream::once(async move { Err(DataFusionError::External(Box::new(e))) })
                                .boxed()
                        }
                    }
                }
            })
            .flatten()
            .fuse();
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), s))
    }
}

pub(crate) async fn provider(
    store: &Store,
    table: TableId,
    v: Option<u64>,
    files: Vec<File>,
    recipes: Vec<Recipe>,
    declared: &BTreeMap<String, String>,
) -> Result<Arc<dyn TableProvider>> {
    let frags: Vec<FileId> =
        files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()).map(|f| f.id).collect();
    let rdr = Arc::new(
        FragmentReader::open(store, table, v.unwrap_or(0), files, (recipes, &BTreeMap::new())).await?,
    );
    let mut fields: Vec<Arc<Field>> = Vec::new();
    for &fid in &frags {
        if let Some(b) = rdr.read(fid, None).await?.try_next().await? {
            merge_fields(&mut fields, b.schema().as_ref());
        }
    }
    let schema = if !fields.is_empty() {
        Arc::new(Schema::new(fields))
    } else {
        let fs = declared
            .iter()
            .map(|(n, t)| Ok(Arc::new(fg_store::schema::field_of(n, Some(t.as_str()))?)))
            .collect::<Result<Vec<_>>>()?;
        Arc::new(Schema::new(fs))
    };
    let st: Arc<dyn PartitionStream> =
        Arc::new(LazyTableStream { schema: schema.clone(), reader: rdr, frags });
    Ok(Arc::new(StreamingTable::try_new(schema, vec![st]).map_err(|e| Error::Failed(e.to_string()))?))
}

pub(crate) fn system_full(_name: &str, p: Arc<dyn TableProvider>) -> Result<Arc<dyn TableProvider>> {
    Ok(p)
}

#[cfg(test)]
#[path = "tests/scan.rs"]
mod tests;
