use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::tables::{
    Tables, cast_unified, index_search, internal_key_column, key_array, key_at, unify,
};
use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, RecordBatch, StringArray};
use arrow::compute::{filter_record_batch, interleave};
use arrow::datatypes::{Field, Schema};
use fg_core::{Error, Key, Result, StoredKey};
use futures::TryStreamExt;
use lance::Dataset;
use lance::deps::datafusion::common::ScalarValue;
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::ScalarIndexParams;

/// Column holding the cell (or parent) key of a cache entry, as a `StoredKey`.
pub const CACHE_KEY: &str = "__fg_key";
/// Name of the scalar index over `__fg_key`.
pub const CACHE_INDEX: &str = "__fg_key_idx";
/// Columns of a per-row op's entry: the table, column and `_id` of the cell it refers to.
pub(crate) const ENTRY_TABLE: &str = "__fg_table";
pub(crate) const ENTRY_COLUMN: &str = "__fg_column";
pub(crate) const ENTRY_ROW: &str = "_id";
/// The job that computed the cell; its outputs are tagged with its id at the version it
/// finished, which holds the cell even after a later job rewrote the row.
const ENTRY_JOB: &str = "_job";

/// One op's cache entries (`store/cache/<op>.lance`). Entries are independent of the table a
/// cell was computed for, so any table's rows can hit them. A per-row op's entry for a cell
/// stored in a table holds no value: it names that cell ([`cell_entries`]), and is a hit
/// while the cell holds its key ([`OpCache::cells`]). A cell of an unnamed column is stored
/// nowhere else, so its entry holds the value (`value`). A 1→N op's entries are its child
/// rows.
///
/// A job probes the entries as they were when it was planned (`snapshot`), with the key
/// index brought up to date just before: entries the job writes itself are never probed, so
/// the probe reads the index and never a tail that grows with the job.
#[derive(Clone)]
pub struct OpCache {
    op: String,
    snapshot: Option<Dataset>,
    /// The row addresses of the entries the key index does not cover yet (its tail, kept
    /// small by `index`), by key: read once, when the cache opens.
    tail: HashMap<StoredKey, Vec<u64>>,
}

/// `cache:<op>` and its latest version, the one a job planned now probes once the caller
/// tags it with the job (GC keeps it, and the blobs its entries name, while the job is
/// kept); its index is brought up to date in the background.
pub async fn snapshot(tables: &Arc<Tables>, op: &str) -> Result<Option<(String, u64)>> {
    let table = format!("cache:{op}");
    let version = tables.latest_version(&table).await?;
    // Keeping the index current reads its statistics: beside the job, never on its path. The
    // job probes the version taken here; its unindexed tail stays under the `index` bound.
    let (t, name) = (tables.clone(), table.clone());
    tokio::spawn(async move {
        if let Err(e) = index(&t, &name).await {
            tracing::warn!(table = %name, "indexing an op cache: {e}");
        }
    });
    Ok(version.map(|v| (table, v)))
}

impl OpCache {
    /// The entries a job probes: the `version` its planning took (`snapshot`, in the job's
    /// plan), else (the cache was made after the job was planned) the latest.
    pub async fn open(tables: &Tables, op: &str, version: Option<u64>) -> Result<OpCache> {
        let table = format!("cache:{op}");
        let snapshot = match version {
            Some(v) => Some(tables.at(&table, v).await?),
            None => tables.latest(&table).await?,
        };
        // Its key index loads with it, and the keys of the entries the index does not
        // cover are read: a stage opens its caches when it starts, beside its first reads,
        // so its lookups make no request for them.
        let mut tail: HashMap<StoredKey, Vec<u64>> = HashMap::new();
        if let Some(ds) = &snapshot {
            let (_, unindexed) = index_search(ds, CACHE_INDEX, CACHE_KEY, Vec::new()).await?;
            if !unindexed.is_empty() {
                let mut sc = ds.scan();
                sc.with_fragments(unindexed);
                sc.project(&[CACHE_KEY]).map_err(Error::storage)?;
                sc.with_row_address();
                let mut stream = sc.try_into_stream().await.map_err(Error::storage)?;
                while let Some(b) = stream.try_next().await.map_err(Error::storage)? {
                    let keys = entry_keys(&b);
                    let addrs = b
                        .column_by_name("_rowaddr")
                        .expect("a scan with row addresses")
                        .as_primitive::<arrow::datatypes::UInt64Type>();
                    for (i, k) in keys.into_iter().enumerate() {
                        if let Some(k) = k {
                            tail.entry(k).or_default().push(addrs.value(i));
                        }
                    }
                }
            }
        }
        Ok(OpCache {
            op: op.to_string(),
            snapshot,
            tail,
        })
    }

    pub fn op_name(&self) -> &str {
        &self.op
    }

    /// Entries whose key is in `keys` (any order; a key may appear more than once if two
    /// jobs computed it concurrently: the values are equal by construction of the key).
    pub async fn lookup(&self, keys: &[Key]) -> Result<Vec<RecordBatch>> {
        let Some(ds) = &self.snapshot else {
            return Ok(Vec::new());
        };
        let want: HashSet<StoredKey> = keys.iter().map(Key::stored).collect();
        tracing::debug!(keys = want.len(), "op cache lookup");
        let values = want
            .iter()
            .map(|k| ScalarValue::FixedSizeBinary(16, Some(k.0.to_vec())))
            .collect();
        let (mut rows, _) = index_search(ds, CACHE_INDEX, CACHE_KEY, values).await?;
        rows.extend(want.iter().filter_map(|k| self.tail.get(k)).flatten());
        let mut out = Vec::new();
        if !rows.is_empty() {
            rows.sort_unstable();
            let b = ds
                .take_rows(&rows, ds.schema().clone())
                .await
                .map_err(Error::storage)?;
            let k = b
                .column_by_name(CACHE_KEY)
                .expect("cache entries hold keys");
            let keep: BooleanArray = (0..b.num_rows())
                .map(|i| Some(key_at(k.as_ref(), i).is_some_and(|k| want.contains(&k))))
                .collect();
            out.push(filter_record_batch(&b, &keep).map_err(Error::storage)?);
        }
        Ok(out)
    }
}

/// Entries for the cells `job` just computed into `column` of `table` (one per key and `_id`).
pub fn cell_entries(
    keys: &[Key],
    table: &str,
    column: &str,
    ids: &[&str],
    job: &str,
) -> Result<RecordBatch> {
    let n = keys.len();
    // Nullable: entries holding a value (an unnamed column) share the dataset and name no cell.
    RecordBatch::try_from_iter_with_nullable([
        (CACHE_KEY, key_array(keys.iter().copied().map(Some)), false),
        (
            ENTRY_TABLE,
            Arc::new(StringArray::from(vec![table; n])) as ArrayRef,
            true,
        ),
        (
            ENTRY_COLUMN,
            Arc::new(StringArray::from(vec![column; n])) as ArrayRef,
            true,
        ),
        (
            ENTRY_ROW,
            Arc::new(StringArray::from(ids.to_vec())) as ArrayRef,
            true,
        ),
        (
            ENTRY_JOB,
            Arc::new(StringArray::from(vec![job; n])) as ArrayRef,
            true,
        ),
    ])
    .map_err(Error::storage)
}

/// The Lance predicate matching the entries of `keys`. A run that refreshes an op deletes
/// them before it appends its own: a probe takes the first entry it finds for a key.
pub fn entries_of(keys: impl IntoIterator<Item = Key>) -> String {
    let list: Vec<String> = keys
        .into_iter()
        .map(|k| format!("X'{}'", k.stored().to_hex()))
        .collect();
    format!("{CACHE_KEY} IN ({})", list.join(", "))
}

/// An entry: the cell it names (table, column, `_id`) and the job that computed it.
struct Entry {
    key: StoredKey,
    table: String,
    column: String,
    id: String,
    job: String,
}

impl OpCache {
    /// The cached cells of `keys`, read from the cells their entries name: a batch of
    /// `__fg_key` and `value` (with the column's field metadata), one row per key found.
    /// Each cell is read from the table's latest version, else from the version its job
    /// finished at; a cell that holds another key in both (or whose version GC removed) is
    /// a miss.
    pub async fn cells(&self, tables: &Tables, keys: &[Key]) -> Result<Option<RecordBatch>> {
        let mut pending = Vec::new();
        let mut found = Found::default();
        for b in &self.lookup(keys).await? {
            let (refs, values) = entries(b);
            pending.extend(refs);
            if !values.is_empty() {
                found.values(b, &values)?;
            }
        }
        // First the latest version of each table, then the versions their jobs finished at.
        let mut latest: HashMap<(String, String), Vec<Entry>> = HashMap::new();
        for e in pending {
            latest
                .entry((e.table.clone(), e.column.clone()))
                .or_default()
                .push(e);
        }
        let mut older: HashMap<(String, String, String), Vec<Entry>> = HashMap::new();
        for ((table, column), want) in latest {
            let Some(ds) = tables.latest(&table).await? else {
                continue;
            };
            for e in found.take(&ds, &column, want).await? {
                older
                    .entry((e.table.clone(), e.column.clone(), e.job.clone()))
                    .or_default()
                    .push(e);
            }
        }
        for ((table, column, job), want) in older {
            let ds = match tables.at_tag(&table, &job).await {
                Ok(ds) => ds,
                Err(Error::VersionGone(_) | Error::NotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            found.take(&ds, &column, want).await?;
        }
        found.batch(&self.op)
    }
}

/// Cells found so far for a lookup.
#[derive(Default)]
struct Found {
    keys: Vec<StoredKey>,
    seen: HashSet<StoredKey>,
    parts: Vec<ArrayRef>,
    at: Vec<(usize, usize)>,
    field: Option<Field>,
}

impl Found {
    /// Take the cells of `want` that `ds` holds under their keys; returns the entries it
    /// does not hold that way.
    async fn take(&mut self, ds: &Dataset, column: &str, want: Vec<Entry>) -> Result<Vec<Entry>> {
        let want: Vec<Entry> = want
            .into_iter()
            .filter(|e| !self.seen.contains(&e.key))
            .collect();
        let ids: Vec<&str> = want.iter().map(|e| e.id.as_str()).collect();
        let Some(b) = Tables::cells(ds, column, &ids).await? else {
            return Ok(want);
        };
        let key_col = b.column_by_name(&internal_key_column(column)).unwrap();
        let row_of: HashMap<&str, usize> = b
            .column_by_name("_id")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .enumerate()
            .filter_map(|(i, id)| id.map(|id| (id, i)))
            .collect();
        let part = self.parts.len();
        let mut rest = Vec::new();
        for e in want {
            match row_of.get(e.id.as_str()) {
                Some(&i) if key_at(key_col.as_ref(), i) == Some(e.key) => {
                    if self.seen.insert(e.key) {
                        self.keys.push(e.key);
                        self.at.push((part, i));
                    }
                }
                _ => rest.push(e),
            }
        }
        let f = b
            .schema()
            .field_with_name(column)
            .map_err(Error::storage)?
            .clone();
        self.part(f, b.column_by_name(column).unwrap().clone())?;
        Ok(rest)
    }

    /// Take the values that entries hold themselves (rows `rows` of `b`).
    fn values(&mut self, b: &RecordBatch, rows: &[(usize, StoredKey)]) -> Result<()> {
        let f = b
            .schema()
            .field_with_name("value")
            .map_err(Error::storage)?
            .clone();
        let part = self.parts.len();
        for (i, k) in rows {
            if self.seen.insert(*k) {
                self.keys.push(*k);
                self.at.push((part, *i));
            }
        }
        self.part(f, b.column_by_name("value").unwrap().clone())
    }

    fn part(&mut self, f: Field, values: ArrayRef) -> Result<()> {
        self.field = Some(match self.field.take() {
            None => f,
            Some(prev) => {
                let t = unify(prev.data_type(), f.data_type()).ok_or_else(|| {
                    Error::Storage(format!("cached cells of {} disagree in type", f.name()))
                })?;
                prev.with_data_type(t)
            }
        });
        self.parts.push(values);
        Ok(())
    }

    fn batch(self, op: &str) -> Result<Option<RecordBatch>> {
        let Some(field) = self.field else {
            return Ok(None);
        };
        if self.keys.is_empty() {
            return Ok(None);
        }
        let parts: Vec<ArrayRef> = self
            .parts
            .iter()
            .map(|a| cast_unified(a, field.data_type()))
            .collect::<Result<_>>()
            .map_err(|e| Error::Storage(format!("cached cells of {op}: {e}")))?;
        let refs: Vec<&dyn Array> = parts.iter().map(|a| a.as_ref()).collect();
        let values = interleave(&refs, &self.at).map_err(Error::storage)?;
        let schema = Schema::new(vec![
            Field::new(CACHE_KEY, crate::tables::key_type(), true),
            Field::new("value", field.data_type().clone(), true)
                .with_metadata(field.metadata().clone()),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![key_array(self.keys.iter().copied().map(Some)), values],
        )
        .map(Some)
        .map_err(Error::storage)
    }
}

/// The entries of a lookup batch: those that name a cell, and (row, key) of those that hold
/// their value. Rows of a 1→N op's entries are neither.
fn entries(b: &RecordBatch) -> (Vec<Entry>, Vec<(usize, StoredKey)>) {
    let keys = entry_keys(b);
    let value = b.column_by_name("value");
    let cols = [ENTRY_TABLE, ENTRY_COLUMN, ENTRY_ROW, ENTRY_JOB].map(|c| b.column_by_name(c));
    let names = match cols {
        [Some(t), Some(c), Some(r), Some(j)] => Some((
            t.as_string::<i32>(),
            c.as_string::<i32>(),
            r.as_string::<i32>(),
            j.as_string::<i32>(),
        )),
        _ => None,
    };
    let (mut refs, mut values) = (Vec::new(), Vec::new());
    for (i, k) in keys.into_iter().enumerate() {
        let Some(key) = k else { continue };
        match &names {
            Some((t, c, r, j)) if t.is_valid(i) => refs.push(Entry {
                key,
                table: t.value(i).to_string(),
                column: c.value(i).to_string(),
                id: r.value(i).to_string(),
                job: j.value(i).to_string(),
            }),
            _ if value.is_some() => values.push((i, key)),
            _ => {}
        }
    }
    (refs, values)
}

/// Entries a probe may scan past the key index before a job's end folds them in.
const UNINDEXED_ROWS: u64 = 10_000;

/// Index the keys of `cache:<op>`, or fold entries into the index once enough are not in it.
pub async fn index(tables: &Tables, table: &str) -> Result<()> {
    match index_now(tables, table).await {
        // Another process (a node runtime on another partition) maintained it first.
        Err(e) if crate::tables::is_commit_conflict(&e) => Ok(()),
        r => r,
    }
}

/// Build the key index of `cache:<op>` again from its entries: after GC deleted entries, the
/// old index still holds their keys.
pub(crate) async fn reindex(tables: &Tables, table: &str) -> Result<()> {
    let Some(mut ds) = tables.latest(table).await? else {
        return Ok(());
    };
    match create(&mut ds).await {
        // A job appended entries meanwhile; its end brings the index up to date.
        Err(e) if crate::tables::is_commit_conflict(&e) => Ok(()),
        r => r,
    }
}

/// Keys per page of the key index: a page is ~10 KB, within a connection's first send
/// window, so a lookup's page costs one round trip; the page table stays small enough for a
/// job's plan to carry (`JobPlan::files`).
const KEYS_PER_PAGE: u64 = 512;

async fn create(ds: &mut Dataset) -> Result<()> {
    let params = ScalarIndexParams {
        params: Some(format!(r#"{{"zone_size":{KEYS_PER_PAGE}}}"#)),
        ..ScalarIndexParams::default()
    };
    ds.create_index(
        &[CACHE_KEY],
        IndexType::BTree,
        Some(CACHE_INDEX.to_string()),
        &params,
        true,
    )
    .await
    .map_err(Error::storage)?;
    Ok(())
}

async fn index_now(tables: &Tables, table: &str) -> Result<()> {
    let Some(mut ds) = tables.latest(table).await? else {
        return Ok(());
    };
    let has = ds
        .load_indices()
        .await
        .map_err(Error::storage)?
        .iter()
        .any(|i| i.name == CACHE_INDEX);
    if has {
        let stats: serde_json::Value = serde_json::from_str(
            &ds.index_statistics(CACHE_INDEX)
                .await
                .map_err(Error::storage)?,
        )
        .map_err(Error::storage)?;
        // A probe scans the unindexed entries; folding them in costs a pass over the index
        // (and its files' PUTs), so it waits until they are a quarter of the indexed ones.
        let unindexed = stats["num_unindexed_rows"].as_u64().unwrap_or(0);
        let indexed = stats["num_indexed_rows"].as_u64().unwrap_or(0);
        if unindexed >= UNINDEXED_ROWS.max(indexed / 4) {
            ds.optimize_indices(&OptimizeOptions::new().index_names(vec![CACHE_INDEX.to_string()]))
                .await
                .map_err(Error::storage)?;
        }
    } else {
        create(&mut ds).await?;
    }
    Ok(())
}

/// The keys of an entries batch.
pub fn entry_keys(batch: &RecordBatch) -> Vec<Option<StoredKey>> {
    match batch.column_by_name(CACHE_KEY) {
        Some(col) => (0..col.len()).map(|i| key_at(col.as_ref(), i)).collect(),
        None => vec![None; batch.num_rows()],
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array};

    use super::*;

    #[tokio::test]
    async fn insert_lookup_index() {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let keys: Vec<Key> = (0..10u8).map(|i| Key::of(&[i])).collect();
        let batch = RecordBatch::try_from_iter([
            (
                CACHE_KEY,
                crate::tables::key_array(keys.iter().copied().map(Some)),
            ),
            (
                "value",
                Arc::new(Int64Array::from((0..10).collect::<Vec<i64>>())) as ArrayRef,
            ),
        ])
        .unwrap();
        tables
            .append_rows("cache:count", vec![batch])
            .await
            .unwrap();
        index(&tables, "cache:count").await.unwrap();
        let cache = OpCache::open(&tables, "count", None).await.unwrap();
        let got = cache
            .lookup(&[keys[3], keys[7], Key::of(b"missing")])
            .await
            .unwrap();
        let n: usize = got.iter().map(|b| b.num_rows()).sum();
        assert_eq!(n, 2);
        let k = entry_keys(&got[0]);
        assert!(k.iter().all(|k| k.is_some()));
        // Entries holding their values (cells of unnamed columns) are cells too.
        let cells = cache.cells(&tables, &[keys[3]]).await.unwrap().unwrap();
        assert_eq!(entry_keys(&cells), vec![Some(keys[3].stored())]);
        let v = cells.column_by_name("value").unwrap();
        assert_eq!(v.as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
    }

    #[tokio::test]
    async fn a_compacted_cache_keeps_its_key_index() {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let keys: Vec<Key> = (0..40u8).map(|i| Key::of(&[i])).collect();
        let entry = |i: usize| {
            RecordBatch::try_from_iter([
                (CACHE_KEY, crate::tables::key_array([Some(keys[i])])),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![i as i64])) as ArrayRef,
                ),
            ])
            .unwrap()
        };
        for i in 0..40 {
            if i == 20 {
                index(&tables, "cache:count").await.unwrap();
            }
            tables
                .append_rows("cache:count", vec![entry(i)])
                .await
                .unwrap();
        }
        tables
            .compact("cache:count", crate::tables::Compaction::Merge)
            .await
            .unwrap();
        let ds = tables.latest("cache:count").await.unwrap().unwrap();
        // Indexed and unindexed entries compact apart: one fragment each.
        assert_eq!(ds.get_fragments().len(), 2);
        let cache = OpCache::open(&tables, "count", None).await.unwrap();
        let got = cache.lookup(&keys).await.unwrap();
        let mut found: Vec<StoredKey> = got.iter().flat_map(entry_keys).flatten().collect();
        found.sort();
        let mut all: Vec<StoredKey> = keys.iter().map(Key::stored).collect();
        all.sort();
        assert_eq!(found, all);
    }

    #[tokio::test]
    async fn entries_naming_cells_and_holding_values_share_a_dataset() {
        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let named = || cell_entries(&[Key::of(b"a")], "t", "c", &["x"], "job-1").unwrap();
        let valued = || {
            RecordBatch::try_from_iter_with_nullable([
                (CACHE_KEY, key_array([Some(Key::of(b"b"))]), false),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![2])) as ArrayRef,
                    true,
                ),
            ])
            .unwrap()
        };
        let writes = [
            vec![vec![named(), valued()]],
            vec![vec![valued(), named()]],
            vec![vec![named()], vec![valued()]],
            vec![vec![valued()], vec![named()]],
        ];
        for (i, batches) in writes.into_iter().enumerate() {
            let table = format!("cache:op{i}");
            for b in batches {
                tables.append_rows(&table, b).await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn entries_hit_while_their_cell_holds_the_key() {
        use crate::tables::{SystemColumns, with_system_columns};
        use arrow::array::StringArray;

        let tmp = fg_testing::TempStore::new();
        let store = crate::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        let tables = Tables::new(store);
        let (k1, k2, other) = (Key::of(b"a"), Key::of(b"b"), Key::of(b"recomputed"));
        let rows = |keys: [Key; 2], values: [&str; 2]| {
            let user = RecordBatch::try_from_iter([
                ("__fg_key_c", key_array(keys.map(Some))),
                (
                    "c",
                    Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
                ),
            ])
            .unwrap();
            with_system_columns(
                SystemColumns {
                    ids: vec!["x".into(), "y".into()],
                    positions: vec![vec![0], vec![1]],
                    job: Some("job-1".into()),
                    parents: None,
                    call: None,
                },
                &user,
            )
            .unwrap()
        };
        let v1 = tables
            .upsert_rows("t", vec![rows([k1, k2], ["one", "two"])])
            .await
            .unwrap()
            .unwrap();
        let entries = cell_entries(&[k1, k2], "t", "c", &["x", "y"], "job-1").unwrap();
        tables.append_rows("cache:op", vec![entries]).await.unwrap();

        let cache = OpCache::open(&tables, "op", None).await.unwrap();
        let got = cache
            .cells(&tables, &[k2, Key::of(b"missing")])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(entry_keys(&got), vec![Some(k2.stored())]);
        let v = got.column_by_name("value").unwrap().as_string::<i32>();
        assert_eq!(v.value(0), "two");

        // The cell of `y` is recomputed under another key: its entry hits only through the
        // version its job finished at.
        tables
            .upsert_rows("t", vec![rows([k1, other], ["one", "new"])])
            .await
            .unwrap();
        assert!(cache.cells(&tables, &[k2]).await.unwrap().is_none());
        tables.tag("t", "job-1", v1).await.unwrap();
        let got = cache.cells(&tables, &[k2]).await.unwrap().unwrap();
        assert_eq!(
            got.column_by_name("value")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "two"
        );
        let got = cache.cells(&tables, &[k1]).await.unwrap().unwrap();
        assert_eq!(
            got.column_by_name("value")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "one"
        );
    }
}
