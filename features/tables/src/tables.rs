use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, AsArray, RecordBatch, RecordBatchIterator, UInt32Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use fg_core::{Error, Result};
use fg_store::Store;
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::NewColumnTransform;
use lance::dataset::refs::Ref;
use lance::dataset::{
    MergeInsertBuilder, MergeInsertWriteMode, WhenMatched, WhenNotMatched, WriteMode, WriteParams,
};
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::ScalarIndexParams;

use crate::schema::{align_to_schema, cast_unified, unify, unify_schemas};

/// Name of the scalar index over `_id`.
pub const ID_INDEX: &str = "__fg_id_idx";
/// Tables smaller than this are scanned; from here on `_id` is indexed.
const ID_INDEX_MIN_ROWS: usize = 50_000;
/// Ids per `IN (...)` probe.
const PROBE_CHUNK: usize = 4096;

/// New values of one computed column: a batch of `_id`, the column, and its internal
/// `__fg_key_<c>` / `__fg_recipe_<c>` columns.
pub struct CellWrite {
    pub batch: RecordBatch,
}

/// Lance datasets of one project. Writes to one table are serialized here (one writer per
/// table per process); reads never block writes.
pub struct Tables {
    store: Store,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) changes: crate::changes::ChangeLog,
}

fn lerr(e: lance::Error) -> Error {
    Error::storage(e)
}

impl Tables {
    pub fn new(store: Store) -> Tables {
        Tables {
            store,
            locks: Mutex::new(HashMap::new()),
            changes: Default::default(),
        }
    }

    /// The latest version of an editable table, updated on every edit made through this
    /// process (`append`, `update`, `delete`).
    pub fn subscribe(&self, table: &str) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe(table)
    }

    /// Edits of an editable table after `version`; `None` once they are too far back.
    pub fn changes_since(&self, table: &str, version: u64) -> Option<crate::changes::Changes> {
        self.changes.since(table, version)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn uri(&self, table: &str) -> String {
        if let Some(sys) = table.strip_prefix("fg.") {
            return self.store.system_uri(sys);
        }
        if let Some(op) = table.strip_prefix("cache:") {
            return self.store.cache_uri(op);
        }
        self.store.table_uri(table)
    }

    fn lock(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_default()
            .clone()
    }

    /// The latest version, or `None` if the table has never been written.
    pub async fn latest(&self, table: &str) -> Result<Option<Dataset>> {
        match Dataset::open(&self.uri(table)).await {
            Ok(ds) => Ok(Some(ds)),
            Err(lance::Error::DatasetNotFound { .. }) | Err(lance::Error::NotFound { .. }) => {
                Ok(None)
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("not found") || s.contains("NotFound") || s.contains("does not exist")
                {
                    Ok(None)
                } else {
                    Err(lerr(e))
                }
            }
        }
    }

    pub async fn latest_version(&self, table: &str) -> Result<Option<u64>> {
        Ok(self.latest(table).await?.map(|d| d.version().version))
    }

    /// A past version. A version removed by GC is `VersionGone`, never another version.
    pub async fn at(&self, table: &str, version: u64) -> Result<Dataset> {
        let ds = self
            .latest(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        ds.checkout_version(version)
            .await
            .map_err(|e| Error::VersionGone(format!("{table} version {version}: {e}")))
    }

    /// The version tagged with a job or call id.
    pub async fn at_tag(&self, table: &str, tag: &str) -> Result<Dataset> {
        let ds = self
            .latest(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        ds.checkout_version(Ref::Tag(tag.to_string()))
            .await
            .map_err(|e| Error::VersionGone(format!("{table} at {tag}: {e}")))
    }

    pub async fn tag_version(&self, table: &str, tag: &str) -> Result<Option<u64>> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(None);
        };
        Ok(ds.tags().get_version(tag).await.ok())
    }

    /// Tag `version` with a job or call id (the reading contract: `lance.dataset(path,
    /// version="<job id>")`). Re-tagging the same id moves it.
    pub async fn tag(&self, table: &str, tag: &str, version: u64) -> Result<()> {
        let Some(ds) = self.latest(table).await? else {
            return Ok(());
        };
        let tags = ds.tags();
        if tags.get_version(tag).await.is_ok() {
            tags.update(tag, version).await.map_err(lerr)?;
        } else {
            tags.create(tag, version).await.map_err(lerr)?;
        }
        Ok(())
    }

    /// Insert rows (system columns first), idempotent by `_id`: a row whose `_id` exists
    /// replaces it. Returns the new Lance version.
    pub async fn upsert_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, true).await
    }

    /// Append rows known to be new (no `_id` check). Returns the new Lance version.
    pub async fn append_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        self.write_rows(table, batches, false).await
    }

    async fn write_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
        merge: bool,
    ) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        match self.latest(table).await? {
            None => {
                let schemas: Vec<SchemaRef> = batches
                    .iter()
                    .map(|b| drop_null_columns(b).schema())
                    .collect();
                let schema = unify_schemas(&schemas)?;
                let aligned = batches
                    .iter()
                    .map(|b| align_to_schema(&drop_null_columns(b), &schema))
                    .collect::<Result<Vec<_>>>()?;
                let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
                let params = WriteParams {
                    mode: WriteMode::Create,
                    ..Default::default()
                };
                let ds = Dataset::write(reader, self.uri(table).as_str(), Some(params))
                    .await
                    .map_err(lerr)?;
                Ok(Some(ds.version().version))
            }
            Some(mut ds) => {
                for b in &batches {
                    Box::pin(add_missing_columns(&mut ds, &b.schema())).await?;
                }
                let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
                let aligned = batches
                    .iter()
                    .map(|b| align_to_schema(&drop_null_columns(b), &schema))
                    .collect::<Result<Vec<_>>>()?;
                let batch = concat_batches(&schema, &aligned).map_err(Error::storage)?;
                let version = if merge {
                    Box::pin(self.merge_rows(table, ds, batch)).await?
                } else {
                    let reader = RecordBatchIterator::new([Ok(batch)], schema);
                    ds.append(reader, None).await.map_err(lerr)?;
                    ds.version().version
                };
                Box::pin(self.maintain_id_index(table)).await?;
                Ok(Some(version))
            }
        }
    }

    /// Upsert by `_id`: rows the table lacks are appended, rows it holds are replaced. Finding
    /// which is which probes the `_id` index, never a join over the whole table.
    async fn merge_rows(&self, table: &str, mut ds: Dataset, batch: RecordBatch) -> Result<u64> {
        let batch = dedupe_rows(table, &batch)?;
        let existing = existing_rows(&ds, &batch).await?;
        check_duplicates(table, &batch, &existing)?;
        let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
        let (new, old): (Vec<u32>, Vec<u32>) = (0..batch.num_rows() as u32)
            .partition(|i| !existing.contains_key(ids.value(*i as usize)));
        let schema = batch.schema();
        if !new.is_empty() {
            let rows = take_rows(&batch, &new)?;
            ds.append(RecordBatchIterator::new([Ok(rows)], schema.clone()), None)
                .await
                .map_err(lerr)?;
        }
        if old.is_empty() {
            return Ok(ds.version().version);
        }
        let rows = take_rows(&batch, &old)?;
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll);
        let job = builder.try_build().map_err(lerr)?;
        let (ds, _) = job
            .execute_reader(RecordBatchIterator::new([Ok(rows)], schema))
            .await
            .map_err(lerr)?;
        Ok(ds.version().version)
    }

    /// Index `_id` once a table is large enough for scans to cost more than the index, and
    /// fold rows appended since into it; lookups, merges and probes then read the index.
    async fn maintain_id_index(&self, table: &str) -> Result<()> {
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(());
        };
        let indexed = ds
            .load_indices()
            .await
            .map_err(lerr)?
            .iter()
            .any(|i| i.name == ID_INDEX);
        if !indexed {
            if ds.count_rows(None).await.map_err(lerr)? < ID_INDEX_MIN_ROWS {
                return Ok(());
            }
            ds.create_index(
                &["_id"],
                IndexType::BTree,
                Some(ID_INDEX.to_string()),
                &ScalarIndexParams::default(),
                true,
            )
            .await
            .map_err(lerr)?;
            return Ok(());
        }
        let stats: serde_json::Value =
            serde_json::from_str(&ds.index_statistics(ID_INDEX).await.map_err(lerr)?)
                .map_err(Error::storage)?;
        if stats["num_unindexed_rows"].as_u64().unwrap_or(0) >= ID_INDEX_MIN_ROWS as u64 {
            ds.optimize_indices(&OptimizeOptions::default())
                .await
                .map_err(lerr)?;
        }
        Ok(())
    }

    /// Write computed cells of existing rows (a partial-schema update by `_id`; rows that do
    /// not exist are ignored). Returns the new Lance version.
    pub async fn write_cells(&self, table: &str, writes: Vec<CellWrite>) -> Result<Option<u64>> {
        let writes: Vec<_> = writes
            .into_iter()
            .filter(|w| w.batch.num_rows() > 0)
            .collect();
        if writes.is_empty() {
            return Ok(None);
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self
            .latest(table)
            .await?
            .ok_or_else(|| Error::NotFound(format!("table {table}")))?;
        let mut version = None;
        for w in writes {
            let batch = drop_null_columns(&w.batch);
            if batch.num_columns() <= 1 {
                continue;
            }
            Box::pin(add_missing_columns(&mut ds, &batch.schema())).await?;
            let full = Schema::from(ds.schema());
            let fields: Vec<Field> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    full.field_with_name(f.name())
                        .cloned()
                        .map_err(Error::storage)
                })
                .collect::<Result<_>>()?;
            let schema = Arc::new(Schema::new(fields));
            let aligned = align_to_schema(&last_per_id(&batch)?, &schema)?;
            let mut builder =
                MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
            // New data files for these columns in the fragments that hold the rows (design §8):
            // rows never move, so a table read with its computed columns stays sequential.
            builder
                .when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::DoNothing)
                .write_mode(MergeInsertWriteMode::RewriteColumns);
            let job = builder.try_build().map_err(lerr)?;
            let reader = RecordBatchIterator::new([Ok(aligned)], schema);
            let (next, _) = job.execute_reader(reader).await.map_err(lerr)?;
            version = Some(next.version().version);
            ds = Arc::try_unwrap(next).unwrap_or_else(|a| (*a).clone());
        }
        Ok(version)
    }

    /// Make the table hold exactly `batches`: rows whose `__fg_hash` is unchanged are left
    /// alone (they keep their `_job`), changed rows are replaced, missing rows deleted.
    pub async fn replace_rows(
        &self,
        table: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return self.delete(table, "true").await;
        }
        if self.latest(table).await?.is_none() {
            return self.append_rows(table, batches).await;
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self.latest(table).await?.unwrap();
        for b in &batches {
            Box::pin(add_missing_columns(&mut ds, &b.schema())).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
        let changed = if schema.field_with_name(crate::HASH_COLUMN).is_ok() {
            WhenMatched::UpdateIf(format!("source.{0} != target.{0}", crate::HASH_COLUMN))
        } else {
            WhenMatched::UpdateAll
        };
        builder
            .when_matched(changed)
            .when_not_matched(WhenNotMatched::InsertAll)
            .when_not_matched_by_source(lance::dataset::WhenNotMatchedBySource::Delete);
        let job = builder.try_build().map_err(lerr)?;
        let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
        let (ds, _) = job.execute_reader(reader).await.map_err(lerr)?;
        Ok(Some(ds.version().version))
    }

    /// Insert new rows and replace rows whose `__fg_hash` differs; identical rows are left
    /// alone (they keep their `_job` and `_pos`). Returns the new version, if any.
    pub async fn sync_rows(&self, table: &str, batches: Vec<RecordBatch>) -> Result<Option<u64>> {
        let batches: Vec<_> = batches.into_iter().filter(|b| b.num_rows() > 0).collect();
        if batches.is_empty() {
            return Ok(None);
        }
        if self.latest(table).await?.is_none() {
            return self.append_rows(table, batches).await;
        }
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let mut ds = self.latest(table).await?.unwrap();
        for b in &batches {
            Box::pin(add_missing_columns(&mut ds, &b.schema())).await?;
        }
        let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
        let aligned = batches
            .iter()
            .map(|b| align_to_schema(&drop_null_columns(b), &schema))
            .collect::<Result<Vec<_>>>()?;
        let before = ds.version().version;
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
        builder
            .when_matched(WhenMatched::UpdateIf(format!(
                "source.{0} != target.{0}",
                crate::HASH_COLUMN
            )))
            .when_not_matched(WhenNotMatched::InsertAll);
        let job = builder.try_build().map_err(lerr)?;
        let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
        let (ds, stats) = job.execute_reader(reader).await.map_err(lerr)?;
        let changed = stats.num_inserted_rows + stats.num_updated_rows + stats.num_deleted_rows > 0;
        Ok((changed && ds.version().version != before).then(|| ds.version().version))
    }

    /// Delete rows matching a Lance SQL predicate. Returns the new version if any row went.
    pub async fn delete(&self, table: &str, predicate: &str) -> Result<Option<u64>> {
        let lock = self.lock(table);
        let _guard = lock.lock().await;
        let Some(mut ds) = self.latest(table).await? else {
            return Ok(None);
        };
        let before = ds.version().version;
        ds.delete(predicate).await.map_err(lerr)?;
        let after = ds.version().version;
        Ok((after != before).then_some(after))
    }

    /// Read a version (or the latest) with optional projection and filter.
    pub async fn scan(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<Vec<RecordBatch>> {
        let mut sc = ds.scan();
        if let Some(cols) = columns {
            let cols: Vec<&String> = cols
                .iter()
                .filter(|c| ds.schema().field(c).is_some())
                .collect();
            sc.project(&cols).map_err(lerr)?;
        }
        if let Some(f) = filter {
            sc.filter(f).map_err(lerr)?;
        }
        sc.batch_size(batch_rows);
        let stream = sc.try_into_stream().await.map_err(lerr)?;
        stream.try_collect().await.map_err(lerr)
    }

    /// A streaming scan, for readers that must not hold a whole table.
    pub async fn scan_stream(
        &self,
        ds: &Dataset,
        columns: Option<&[String]>,
        filter: Option<&str>,
        batch_rows: usize,
    ) -> Result<lance::dataset::scanner::DatasetRecordBatchStream> {
        let mut sc = ds.scan();
        if let Some(cols) = columns {
            let cols: Vec<&String> = cols
                .iter()
                .filter(|c| ds.schema().field(c).is_some())
                .collect();
            sc.project(&cols).map_err(lerr)?;
        }
        if let Some(f) = filter {
            sc.filter(f).map_err(lerr)?;
        }
        sc.batch_size(batch_rows);
        sc.try_into_stream().await.map_err(lerr)
    }
}

fn take_rows(b: &RecordBatch, rows: &[u32]) -> Result<RecordBatch> {
    arrow::compute::take_record_batch(b, &UInt32Array::from(rows.to_vec())).map_err(Error::storage)
}

/// `_pos` of a row as a list of positions.
fn pos_of(b: &RecordBatch, i: usize) -> Option<Vec<u64>> {
    let p = b.column_by_name("_pos")?.as_list::<i32>();
    let v = p.value(i);
    let v = v.as_primitive::<arrow::datatypes::UInt64Type>();
    Some(v.values().to_vec())
}

fn job_of(b: &RecordBatch, i: usize) -> Option<String> {
    let j = b.column_by_name("_job")?.as_string::<i32>();
    (!j.is_null(i)).then(|| j.value(i).to_string())
}

/// One row per `_id` in a write. The same `_id` at the same `_pos` is a retry (the later
/// row wins); at another `_pos`, written by the same job, it is a duplicate `_id`.
fn dedupe_rows(table: &str, b: &RecordBatch) -> Result<RecordBatch> {
    let ids = b.column_by_name("_id").unwrap().as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        if let Some(prev) = last.insert(ids.value(i), i as u32) {
            let (p, q) = (prev as usize, i);
            if job_of(b, p).is_some()
                && job_of(b, p) == job_of(b, q)
                && pos_of(b, p) != pos_of(b, q)
            {
                return Err(Error::Definition(format!(
                    "duplicate _id {:?} in {table}",
                    ids.value(i)
                )));
            }
        }
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}

/// Rows of `ds` whose `_id` is in `batch`: `_id` → (`_pos`, `_job`).
async fn existing_rows(
    ds: &Dataset,
    batch: &RecordBatch,
) -> Result<HashMap<String, (Option<Vec<u64>>, Option<String>)>> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    let mut out = HashMap::new();
    let all: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
    for chunk in all.chunks(PROBE_CHUNK) {
        let list = chunk
            .iter()
            .map(|s| format!("'{}'", s.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",");
        let mut sc = ds.scan();
        let cols: Vec<&str> = ["_id", "_pos", "_job"]
            .into_iter()
            .filter(|c| ds.schema().field(c).is_some())
            .collect();
        sc.project(&cols).map_err(lerr)?;
        sc.filter(&format!("_id IN ({list})")).map_err(lerr)?;
        let found: Vec<RecordBatch> = sc
            .try_into_stream()
            .await
            .map_err(lerr)?
            .try_collect()
            .await
            .map_err(lerr)?;
        for b in found {
            let fid = b.column(0).as_string::<i32>();
            for i in 0..b.num_rows() {
                out.insert(fid.value(i).to_string(), (pos_of(&b, i), job_of(&b, i)));
            }
        }
    }
    Ok(out)
}

/// A row that already exists, committed by the same job at another position, is a second
/// row with that `_id` (design §3.3: a duplicate `_id` is an error).
fn check_duplicates(
    table: &str,
    batch: &RecordBatch,
    existing: &HashMap<String, (Option<Vec<u64>>, Option<String>)>,
) -> Result<()> {
    let ids = batch.column_by_name("_id").unwrap().as_string::<i32>();
    for i in 0..batch.num_rows() {
        if let Some((pos, job)) = existing.get(ids.value(i))
            && job.is_some()
            && *job == job_of(batch, i)
            && *pos != pos_of(batch, i)
        {
            return Err(Error::Definition(format!(
                "duplicate _id {:?} in {table}",
                ids.value(i)
            )));
        }
    }
    Ok(())
}

/// Keep the last row of each `_id` (a retried batch may write the same cell twice in one
/// commit; the later value wins).
fn last_per_id(b: &RecordBatch) -> Result<RecordBatch> {
    let Some(ids) = b.column_by_name("_id") else {
        return Ok(b.clone());
    };
    let ids = ids.as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        last.insert(ids.value(i), i as u32);
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}

/// Columns whose type is Null carry no information; Lance cannot store them, and a reader
/// sees them as NULL anyway.
fn drop_null_columns(b: &RecordBatch) -> RecordBatch {
    let keep: Vec<usize> = (0..b.num_columns())
        .filter(|&i| b.schema().field(i).data_type() != &DataType::Null)
        .collect();
    if keep.len() == b.num_columns() {
        b.clone()
    } else {
        b.project(&keep).expect("projection of existing columns")
    }
}

/// Make the dataset able to store `schema`: columns it lacks are added (all NULL), and a
/// column whose stored type is narrower than the unified type (design's unification rule,
/// `schema::unify`) is rewritten at that type. A type that does not unify is an error.
async fn add_missing_columns(ds: &mut Dataset, schema: &SchemaRef) -> Result<()> {
    let existing = Schema::from(ds.schema());
    for f in schema.fields() {
        let Ok(stored) = existing.field_with_name(f.name()) else {
            continue;
        };
        let t = unify(stored.data_type(), f.data_type()).ok_or_else(|| {
            Error::Storage(format!(
                "column {} has type {} but the table stores {}",
                f.name(),
                f.data_type(),
                stored.data_type()
            ))
        })?;
        if &t != stored.data_type() {
            Box::pin(widen_column(ds, stored, t)).await?;
        }
    }
    let existing = Schema::from(ds.schema());
    let new: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|f| f.data_type() != &DataType::Null && existing.field_with_name(f.name()).is_err())
        .map(|f| f.as_ref().clone().with_nullable(true))
        .collect();
    if new.is_empty() {
        return Ok(());
    }
    let with_meta: Vec<(String, std::collections::HashMap<String, String>)> = new
        .iter()
        .filter(|f| !f.metadata().is_empty())
        .map(|f| (f.name().clone(), f.metadata().clone()))
        .collect();
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(Schema::new(new))),
        None,
        None,
    )
    .await
    .map_err(lerr)?;
    // Adding columns keeps types but not field metadata; the metadata tells readers how to
    // rebuild values (dataclass, blob, pickle), so it is set explicitly.
    for (name, meta) in with_meta {
        set_metadata(ds, &name, meta).await?;
    }
    Ok(())
}

async fn set_metadata(
    ds: &mut Dataset,
    name: &str,
    meta: std::collections::HashMap<String, String>,
) -> Result<()> {
    ds.update_field_metadata()
        .replace(name, meta.into_iter().collect::<Vec<_>>())
        .map_err(lerr)?
        .await
        .map_err(lerr)?;
    Ok(())
}

/// Rewrite one column at a wider type: the values cast into a new column (data files in
/// the same fragments), the old column dropped, the new one renamed to its name.
async fn widen_column(ds: &mut Dataset, stored: &Field, to: DataType) -> Result<()> {
    const TMP: &str = "__fg_widen";
    let name = stored.name().clone();
    let out = Arc::new(Schema::new(vec![Field::new(TMP, to.clone(), true)]));
    let mapper = {
        let (name, out, to) = (name.clone(), out.clone(), to.clone());
        move |b: &RecordBatch| -> lance::Result<RecordBatch> {
            let col = b.column_by_name(&name).expect("read column");
            let cast =
                cast_unified(col, &to).map_err(|e| lance::Error::invalid_input(e.to_string()))?;
            RecordBatch::try_new(out.clone(), vec![cast])
                .map_err(|e| lance::Error::invalid_input(e.to_string()))
        }
    };
    ds.add_columns(
        NewColumnTransform::BatchUDF(lance::dataset::BatchUDF {
            mapper: Box::new(mapper),
            output_schema: out,
            result_checkpoint: None,
        }),
        Some(vec![name.clone()]),
        None,
    )
    .await
    .map_err(lerr)?;
    ds.drop_columns(&[name.as_str()]).await.map_err(lerr)?;
    ds.alter_columns(&[lance::dataset::ColumnAlteration::new(TMP.into()).rename(name.clone())])
        .await
        .map_err(lerr)?;
    if !stored.metadata().is_empty() {
        set_metadata(ds, &name, stored.metadata().clone()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, Int64Array, StringArray};

    use super::*;
    use crate::columns::{SystemColumns, with_system_columns};

    fn rows(ids: &[&str], vals: &[i64], start: u64) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vals.to_vec())) as arrow::array::ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![start + i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn upsert_cells_tags_versions() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let v1 = t
            .upsert_rows("t", vec![rows(&["a", "b"], &[1, 2], 0)])
            .await
            .unwrap()
            .unwrap();
        t.tag("t", "job-aaa", v1).await.unwrap();
        let v2 = t
            .upsert_rows("t", vec![rows(&["b", "c"], &[20, 3], 1)])
            .await
            .unwrap()
            .unwrap();
        assert!(v2 > v1);
        let ds = t.latest("t").await.unwrap().unwrap();
        assert_eq!(
            ds.count_rows(None).await.unwrap(),
            3,
            "upsert is idempotent by _id"
        );

        let cells = RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(StringArray::from(vec!["a", "c"])) as arrow::array::ArrayRef,
            ),
            (
                "y",
                Arc::new(StringArray::from(vec!["A", "C"])) as arrow::array::ArrayRef,
            ),
        ])
        .unwrap();
        t.write_cells("t", vec![CellWrite { batch: cells }])
            .await
            .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(
                &ds,
                Some(&["_id".into(), "y".into()]),
                Some("y IS NOT NULL"),
                100,
            )
            .await
            .unwrap();
        let n: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);

        let old = t.at_tag("t", "job-aaa").await.unwrap();
        assert_eq!(old.count_rows(None).await.unwrap(), 2);
        let b = &t
            .scan(&old, Some(&["x".into()]), Some("_id = 'b'"), 10)
            .await
            .unwrap()[0];
        assert_eq!(
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        assert!(t.at("t", 999).await.is_err());
        assert!(t.delete("t", "_id = 'a'").await.unwrap().is_some());
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            2
        );
        let _ = b.column(0).len();
    }
}

#[cfg(test)]
mod replace_tests {
    use arrow::array::{Array, ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::columns::{SystemColumns, with_system_columns};

    fn rows(ids: &[&str], vals: &[i64]) -> RecordBatch {
        let user = RecordBatch::try_from_iter([
            ("x", Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef),
            (
                crate::HASH_COLUMN,
                Arc::new(StringArray::from(
                    vals.iter().map(|v| v.to_string()).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn replace_and_sync_rows() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.replace_rows("v", vec![rows(&["a", "b", "c"], &[1, 2, 3])])
            .await
            .unwrap();
        t.replace_rows("v", vec![rows(&["b", "d"], &[20, 4])])
            .await
            .unwrap();
        let ds = t.latest("v").await.unwrap().unwrap();
        let mut ids: Vec<String> = t
            .scan(&ds, Some(&["_id".into()]), None, 100)
            .await
            .unwrap()
            .iter()
            .flat_map(|b| {
                let s = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
                (0..s.len())
                    .map(|i| s.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["b", "d"]);
        t.replace_rows("v", vec![]).await.unwrap();
        let ds = t.latest("v").await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 0);
        t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap();
        assert_eq!(
            t.sync_rows("v", vec![rows(&["a"], &[1])]).await.unwrap(),
            None,
            "an unchanged row is not rewritten"
        );
        assert!(
            t.sync_rows("v", vec![rows(&["a"], &[2])])
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[cfg(test)]
mod layout_tests {
    use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
    use arrow::compute::concat_batches;

    use super::*;
    use crate::columns::{SystemColumns, with_system_columns};

    fn rows(ids: std::ops::Range<u64>) -> RecordBatch {
        let n = (ids.end - ids.start) as usize;
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.clone().map(|i| format!("r{i}")).collect(),
                positions: ids.map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .map(|b| {
            assert_eq!(b.num_rows(), n);
            b
        })
        .unwrap()
    }

    fn cells(ids: &[&str]) -> CellWrite {
        let batch = RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
            (
                "y",
                Arc::new(StringArray::from(
                    ids.iter().map(|i| format!("Y{i}")).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
        ])
        .unwrap();
        CellWrite { batch }
    }

    /// Fragment ids and, per fragment, its row count and data files (path, field ids).
    fn layout(ds: &Dataset) -> Vec<(u64, usize, Vec<(String, Vec<i32>)>)> {
        ds.get_fragments()
            .iter()
            .map(|f| {
                let m = f.metadata();
                (
                    m.id,
                    m.physical_rows.unwrap_or(0),
                    m.files
                        .iter()
                        .map(|d| (d.path.to_string(), d.fields.to_vec()))
                        .collect(),
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn cells_are_data_files_in_their_rows_fragments() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        for k in 0..3u64 {
            t.append_rows("t", vec![rows(k * 10..k * 10 + 10)])
                .await
                .unwrap();
        }
        let before = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(before.len(), 3);

        // A computed column over every row: one new data file per fragment, no new fragment.
        let all: Vec<String> = (0..30).map(|i| format!("r{i}")).collect();
        let all: Vec<&str> = all.iter().map(String::as_str).collect();
        t.write_cells("t", vec![cells(&all)]).await.unwrap();
        let after = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(
            after.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
            before.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
            "rows stay in their fragments"
        );
        for (b, a) in before.iter().zip(&after) {
            assert_eq!(a.2.len(), b.2.len() + 1, "the column is one more data file");
        }

        // Recomputing one cell rewrites the column in that row's fragment only.
        t.write_cells("t", vec![cells(&["r12"])]).await.unwrap();
        let again = layout(&t.latest("t").await.unwrap().unwrap());
        assert_eq!(again[0].2, after[0].2);
        assert_eq!(again[2].2, after[2].2);
        assert_ne!(again[1].2, after[1].2);

        // A scan returns the rows in append order with their cells.
        let ds = t.latest("t").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        let ids = b.column(0).as_string::<i32>();
        let ys = b.column(1).as_string::<i32>();
        assert_eq!(ids.value(12), "r12");
        assert_eq!(ys.value(12), "Yr12");
        assert_eq!(ys.value(29), "Yr29");
    }
}

#[cfg(test)]
mod upsert_tests {
    use arrow::array::{ArrayRef, Int64Array};

    use super::*;
    use crate::columns::{SystemColumns, with_system_columns};

    fn rows(ids: &[String], pos: &[u64], job: &str) -> RecordBatch {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(pos.iter().map(|p| *p as i64))) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: ids.to_vec(),
                positions: pos.iter().map(|p| vec![*p]).collect(),
                job: Some(job.into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    fn ids(r: std::ops::Range<u64>) -> Vec<String> {
        r.map(|i| format!("r{i}")).collect()
    }

    #[tokio::test]
    async fn duplicate_ids_across_commits_fail_retries_do_not() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        t.upsert_rows("t", vec![rows(&ids(0..3), &[0, 1, 2], "job-a")])
            .await
            .unwrap();
        // The same rows again (a retried commit) replace themselves.
        t.upsert_rows("t", vec![rows(&ids(1..3), &[1, 2], "job-a")])
            .await
            .unwrap();
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            3
        );
        // A later batch of the same job yielding an existing _id at a new position fails.
        let err = t
            .upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-a")])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate _id \"r1\""), "{err}");
        // Within one write, too.
        let err = t
            .upsert_rows(
                "t",
                vec![rows(&["r9".into(), "r9".into()], &[9, 10], "job-a")],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("duplicate _id \"r9\""), "{err}");
        // Another job recomputing the table replaces the row.
        t.upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-b")])
            .await
            .unwrap();
        assert_eq!(
            t.latest("t")
                .await
                .unwrap()
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn large_tables_index_their_ids() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let n = ID_INDEX_MIN_ROWS as u64 + 10;
        let pos: Vec<u64> = (0..n).collect();
        t.upsert_rows("t", vec![rows(&ids(0..n), &pos, "job-a")])
            .await
            .unwrap();
        t.upsert_rows(
            "t",
            vec![rows(
                &ids(n..n + 5),
                &[n, n + 1, n + 2, n + 3, n + 4],
                "job-a",
            )],
        )
        .await
        .unwrap();
        let ds = t.latest("t").await.unwrap().unwrap();
        let idx = ds.load_indices().await.unwrap();
        assert!(idx.iter().any(|i| i.name == ID_INDEX));
        assert_eq!(ds.count_rows(None).await.unwrap() as u64, n + 5);
        // A probe of new and existing ids through the index finds exactly the existing ones.
        let probe = rows(
            &["r3".into(), "zz".into(), format!("r{}", n + 4)],
            &[3, 0, n + 4],
            "job-a",
        );
        assert_eq!(existing_rows(&ds, &probe).await.unwrap().len(), 2);
    }
}

#[cfg(test)]
mod evolution_tests {
    use arrow::array::{ArrayRef, AsArray, Float64Array, Int64Array, StructArray};
    use arrow::compute::concat_batches;
    use arrow::datatypes::{Fields, Float64Type, Int64Type};

    use super::*;
    use crate::columns::{SystemColumns, with_system_columns};

    fn rows(start: u64, value: ArrayRef, extra: ArrayRef) -> RecordBatch {
        let n = value.len() as u64;
        let user = RecordBatch::try_from_iter([("value", value), ("score", extra)]).unwrap();
        with_system_columns(
            SystemColumns {
                ids: (start..start + n).map(|i| format!("r{i}")).collect(),
                positions: (start..start + n).map(|i| vec![i]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    fn record(fields: &[(&str, ArrayRef)]) -> ArrayRef {
        Arc::new(
            StructArray::try_new(
                Fields::from(
                    fields
                        .iter()
                        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
                        .collect::<Vec<_>>(),
                ),
                fields.iter().map(|(_, a)| a.clone()).collect(),
                None,
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn yields_whose_fields_grow_and_widen_across_commits() {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let t = Tables::new(store);
        let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        let floats = |v: Vec<f64>| Arc::new(Float64Array::from(v)) as ArrayRef;
        // Commit 1: dicts {step}; score as int.
        t.upsert_rows(
            "y",
            vec![rows(
                0,
                record(&[("step", ints(vec![0, 1]))]),
                ints(vec![1, 2]),
            )],
        )
        .await
        .unwrap();
        // Commit 2: dicts {step, lr} and a float score; commit 3: back to {step} only.
        t.upsert_rows(
            "y",
            vec![rows(
                2,
                record(&[("step", ints(vec![2])), ("lr", floats(vec![0.5]))]),
                floats(vec![2.5]),
            )],
        )
        .await
        .unwrap();
        t.append_rows(
            "y",
            vec![rows(3, record(&[("step", ints(vec![3]))]), ints(vec![4]))],
        )
        .await
        .unwrap();
        let ds = t.latest("y").await.unwrap().unwrap();
        let out = t
            .scan(&ds, Some(&["value".into(), "score".into()]), None, 100)
            .await
            .unwrap();
        let b = concat_batches(&out[0].schema(), &out).unwrap();
        assert_eq!(b.num_rows(), 4);
        let v = b.column(0).as_struct();
        let lr = v
            .column_by_name("lr")
            .unwrap()
            .as_primitive::<Float64Type>();
        let step = v
            .column_by_name("step")
            .unwrap()
            .as_primitive::<Int64Type>();
        assert_eq!(
            (0..4).map(|i| step.value(i)).collect::<Vec<_>>(),
            [0, 1, 2, 3]
        );
        assert_eq!(
            (0..4).map(|i| lr.is_valid(i)).collect::<Vec<_>>(),
            [false, false, true, false]
        );
        let score = b.column(1).as_primitive::<Float64Type>();
        assert_eq!(score.values().to_vec(), [1.0, 2.0, 2.5, 4.0]);
        // A type that does not unify fails, naming the column.
        let err = t
            .append_rows(
                "y",
                vec![rows(
                    9,
                    record(&[("step", ints(vec![9]))]),
                    Arc::new(arrow::array::StringArray::from(vec!["x"])) as ArrayRef,
                )],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("column score"), "{err}");
    }
}
