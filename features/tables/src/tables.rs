use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::array::{RecordBatch, RecordBatchIterator};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use fg_core::{Error, Result};
use fg_store::Store;
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::NewColumnTransform;
use lance::dataset::refs::Ref;
use lance::dataset::{MergeInsertBuilder, WhenMatched, WhenNotMatched, WriteMode, WriteParams};

use crate::schema::align_to_schema;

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
        let first = drop_null_columns(&batches[0]);
        match self.latest(table).await? {
            None => {
                let schema = first.schema();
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
                    add_missing_columns(&mut ds, &b.schema()).await?;
                }
                let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
                let aligned = batches
                    .iter()
                    .map(|b| align_to_schema(&drop_null_columns(b), &schema))
                    .collect::<Result<Vec<_>>>()?;
                if merge {
                    let ds = Arc::new(ds);
                    let mut builder =
                        MergeInsertBuilder::try_new(ds, vec!["_id".to_string()]).map_err(lerr)?;
                    builder
                        .when_matched(WhenMatched::UpdateAll)
                        .when_not_matched(WhenNotMatched::InsertAll);
                    let job = builder.try_build().map_err(lerr)?;
                    let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
                    let (ds, _) = job.execute_reader(reader).await.map_err(lerr)?;
                    Ok(Some(ds.version().version))
                } else {
                    let reader = RecordBatchIterator::new(aligned.into_iter().map(Ok), schema);
                    ds.append(reader, None).await.map_err(lerr)?;
                    Ok(Some(ds.version().version))
                }
            }
        }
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
            add_missing_columns(&mut ds, &batch.schema()).await?;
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
            let aligned = align_to_schema(&batch, &schema)?;
            let mut builder =
                MergeInsertBuilder::try_new(Arc::new(ds), vec!["_id".to_string()]).map_err(lerr)?;
            builder
                .when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::DoNothing);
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
            add_missing_columns(&mut ds, &b.schema()).await?;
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
            add_missing_columns(&mut ds, &b.schema()).await?;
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

async fn add_missing_columns(ds: &mut Dataset, schema: &SchemaRef) -> Result<()> {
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
        ds.update_field_metadata()
            .replace(name.as_str(), meta.into_iter().collect::<Vec<_>>())
            .map_err(lerr)?
            .await
            .map_err(lerr)?;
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
