//! A table's scalar indexes (design §8): a BTREE on `_id` and on each column `index=` names,
//! and a ZONEMAP (the minimum and maximum of every 8192 rows) on every other scalar column.
//! Lance's scanner answers filters on those columns from them; fragments an index does not
//! cover are scanned. They are maintained after each commit (`Tables::maintain_indexes`):
//! built once a table is large enough for scans to cost more than reading them, and folded
//! over the fragments appended since, never rebuilt per commit.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use fg_core::{Error, Result};
use lance::Dataset;
use lance::dataset::transaction::{Operation, Transaction};
use lance::index::{CreateIndexBuilder, DatasetIndexExt};
use lance::table::format::{Fragment, IndexMetadata};
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};

use crate::tables::columns::is_internal;
use crate::tables::handle::{FRAGMENT_ROWS, Tables, is_commit_conflict, lerr};
use crate::tables::refs::RefTarget;

/// Name of the BTREE over `_id`.
pub const ID_INDEX: &str = "__fg_id_idx";
/// Tables smaller than this are scanned; from here on `_id` is indexed.
pub(crate) const ID_INDEX_MIN_ROWS: u64 = 50_000;
/// Fragments a BTREE leaves unindexed before they get a delta segment: each commit scans
/// those (a lookup of its `_id`s), so a commit reads a bounded number of files.
const UNINDEXED_FRAGMENTS: usize = 8;
/// Delta segments a BTREE keeps before they are merged into one.
const DELTAS: usize = 16;
/// Names of the BTREE over an `index=` column and of the zone map over any other column.
const BTREE_PREFIX: &str = "__fg_btree_";
const ZONE_PREFIX: &str = "__fg_zone_";
/// Rows a table has before its zone maps are built, and rows they leave unindexed before
/// they are folded: a fold reads only those rows, so each row is read once.
const ZONE_ROWS: u64 = FRAGMENT_ROWS as u64;

/// Whether `field` takes a scalar index: numbers, strings, booleans, dates and timestamps,
/// but not file columns (blob hashes) and not nested or binary columns.
pub fn is_scalar(field: &Field) -> bool {
    use DataType::*;
    !field.metadata().contains_key("fg.blob")
        && matches!(
            field.data_type(),
            Boolean
                | Int8
                | Int16
                | Int32
                | Int64
                | UInt8
                | UInt16
                | UInt32
                | UInt64
                | Float32
                | Float64
                | Utf8
                | LargeUtf8
                | Date32
                | Date64
                | Timestamp(..)
        )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// `_id` or an `index=` column: exact lookups and ranges.
    BTree,
    Zone,
}

/// The index one column of a table should have.
struct Wanted {
    name: String,
    column: String,
    kind: Kind,
}

/// The indexes `schema` should have, with `btrees` the `index=` columns.
fn wanted(schema: &Schema, btrees: &[String]) -> Vec<Wanted> {
    schema
        .fields()
        .iter()
        .filter(|f| !is_internal(f.name()) && is_scalar(f))
        .map(|f| {
            let column = f.name().clone();
            let (name, kind) = if column == "_id" {
                (ID_INDEX.to_string(), Kind::BTree)
            } else if btrees.contains(&column) {
                (format!("{BTREE_PREFIX}{column}"), Kind::BTree)
            } else {
                (format!("{ZONE_PREFIX}{column}"), Kind::Zone)
            };
            Wanted { name, column, kind }
        })
        .collect()
}

pub(crate) fn ours(name: &str) -> bool {
    name == ID_INDEX || name.starts_with(BTREE_PREFIX) || name.starts_with(ZONE_PREFIX)
}

/// The `index=` columns of a table that has no list set in this process: its BTREEs.
fn existing_btrees(indices: &[IndexMetadata]) -> Vec<String> {
    let mut cols: Vec<String> = indices
        .iter()
        .filter_map(|i| i.name.strip_prefix(BTREE_PREFIX).map(str::to_string))
        .collect();
    cols.sort();
    cols.dedup();
    cols
}

/// Check `index=` columns against a table's schema: each one exists and is scalar.
pub fn check_index_columns(table: &str, schema: &Schema, columns: &[String]) -> Result<()> {
    for c in columns {
        match schema.field_with_name(c) {
            Err(_) => {
                return Err(Error::Definition(format!(
                    "{table}: index= names {c:?}, which is not a column of the table"
                )));
            }
            Ok(f) if is_internal(c) || !is_scalar(f) => {
                return Err(Error::Definition(format!(
                    "{table}: index= names {c:?}, of type {}: only numbers, strings, booleans, \
                     dates and timestamps are indexed",
                    f.data_type()
                )));
            }
            Ok(_) => {}
        }
    }
    Ok(())
}

impl Tables {
    /// Set the `index=` columns of `table` (`p.table`, `p.view`) and, when it exists, build
    /// and drop its BTREEs to match; otherwise they are built after its first commit. Fails
    /// for a column the table has that is not scalar, and for one it lacks unless the
    /// table's rows may still bring it: `coming` lists the columns that may still appear
    /// (computed columns), `None` when any may (an op's yields).
    pub async fn set_index(
        &self,
        table: &str,
        columns: &[String],
        coming: Option<&[String]>,
    ) -> Result<()> {
        let ds = self.latest(table).await?;
        if let Some(ds) = &ds {
            let schema = Schema::from(ds.schema());
            let check: Vec<String> = columns
                .iter()
                .filter(|c| {
                    schema.field_with_name(c).is_ok() || coming.is_some_and(|m| !m.contains(c))
                })
                .cloned()
                .collect();
            check_index_columns(table, &schema, &check)?;
        }
        let mut columns = columns.to_vec();
        columns.sort();
        self.index_columns
            .lock()
            .unwrap()
            .insert(table.to_string(), columns);
        match ds {
            Some(ds) => self.maintain_indexes_at(table, ds).await,
            None => Ok(()),
        }
    }

    /// Build and fold `table`'s indexes after a commit.
    pub async fn maintain_indexes(&self, table: &str) -> Result<()> {
        match self.latest(table).await? {
            Some(ds) => self.maintain_indexes_at(table, ds).await,
            None => Ok(()),
        }
    }

    /// [`Tables::maintain_indexes`] on `ds`, a version of `table` just committed.
    pub(crate) async fn maintain_indexes_at(&self, table: &str, ds: Dataset) -> Result<()> {
        self.committed(table, &ds);
        // A system table's indexes are kept beside its commit: a log's reply does not wait
        // for them, a job's end does.
        let deferred = DEFER_UPKEEP.try_with(|d| *d).unwrap_or(false) || table.starts_with("fg.");
        if let Some(later) = self
            .upkeep_later
            .lock()
            .unwrap()
            .as_ref()
            .filter(|_| deferred)
        {
            self.upkeep_pending
                .send_modify(|m| *m.entry(table.to_string()).or_default() += 1);
            if later.send(table.to_string()).is_ok() {
                return Ok(());
            }
            self.upkeep_pending.send_modify(|m| unpend(m, table, 1));
        }
        self.upkeep_at(table, ds).await
    }

    /// Commits of `this` made within `defer_upkeep_in` leave their index upkeep to a task
    /// beside them: one table at a time, each table once however many commits it had
    /// meanwhile.
    pub fn defer_upkeep(this: &Arc<Self>) {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        *this.upkeep_later.lock().unwrap() = Some(tx);
        let weak = Arc::downgrade(this);
        tokio::spawn(async move {
            while let Some(first) = rx.recv().await {
                let mut due = std::collections::BTreeMap::from([(first, 1)]);
                while let Ok(t) = rx.try_recv() {
                    *due.entry(t).or_default() += 1;
                }
                let Some(tables) = weak.upgrade() else { return };
                for (table, n) in due {
                    if let Err(e) = tables.upkeep(&table).await {
                        tracing::warn!(%table, "index upkeep: {e}");
                    }
                    tables.upkeep_pending.send_modify(|m| unpend(m, &table, n));
                }
            }
        });
    }

    /// Wait for the index upkeep of the commits to `tables`, and to system tables, made so
    /// far (`defer_upkeep`).
    pub async fn upkept(&self, tables: &[String]) {
        let mut rx = self.upkeep_pending.subscribe();
        let _ = rx
            .wait_for(|m| {
                m.keys()
                    .all(|t| !t.starts_with("fg.") && !tables.contains(t))
            })
            .await;
    }

    /// Bring `table`'s indexes up to date with its latest version.
    pub async fn upkeep(&self, table: &str) -> Result<()> {
        match self.latest(table).await? {
            Some(ds) => self.upkeep_at(table, ds).await,
            None => Ok(()),
        }
    }

    async fn upkeep_at(&self, table: &str, ds: Dataset) -> Result<()> {
        // A compaction runs: it maintains the indexes once it commits.
        let maintenance = self.maintenance(table);
        let Ok(_maintaining) = maintenance.try_lock() else {
            return Ok(());
        };
        match self.maintain_indexes_now(table, ds).await {
            // Another process maintained them first.
            Err(e) if is_commit_conflict(&e) => Ok(()),
            r => r,
        }
    }

    /// Fold each of `ds`'s indexes into one segment that covers every fragment of `table`.
    pub(crate) async fn fold_indexes(&self, table: &str, mut ds: Dataset) -> Result<()> {
        let indices = ds.load_indices().await.map_err(lerr)?;
        let mut segments: HashMap<&str, usize> = HashMap::new();
        for i in indices.iter().filter(|i| ours(&i.name)) {
            *segments.entry(i.name.as_str()).or_default() += 1;
        }
        let mut fold: HashMap<usize, Vec<String>> = HashMap::new();
        for (name, n) in segments {
            fold.entry(n).or_default().push(name.to_string());
        }
        for (merged, names) in fold {
            let options = OptimizeOptions::new()
                .num_indices_to_merge(Some(merged))
                .index_names(names);
            match ds.optimize_indices(&options).await.map_err(lerr) {
                Err(e) if is_commit_conflict(&e) => return Ok(()),
                r => r?,
            }
        }
        self.committed(table, &ds);
        Ok(())
    }

    pub(crate) async fn maintain_indexes_now(&self, table: &str, mut ds: Dataset) -> Result<()> {
        // An op cache is probed by key (`crate::cache::OpCache`), never by a column; a view kept
        // as references holds runs, not rows: its rows are its input's.
        if table.starts_with("cache:") || RefTarget::of(&ds).is_some() {
            return Ok(());
        }
        let indices = ds.load_indices().await.map_err(lerr)?;
        let schema = Schema::from(ds.schema());
        let set = self.index_columns.lock().unwrap().get(table).cloned();
        let btrees = set.unwrap_or_else(|| existing_btrees(&indices));
        let wanted = wanted(&schema, &btrees);
        let mut segments: HashMap<&str, Vec<&IndexMetadata>> = HashMap::new();
        for i in indices.iter().filter(|i| ours(&i.name)) {
            segments.entry(i.name.as_str()).or_default().push(i);
        }
        let names: HashSet<&str> = wanted.iter().map(|w| w.name.as_str()).collect();
        // Row counts from the manifest alone: Lance's index statistics open the index and
        // read every fragment's deletions, a cost that grows with each commit.
        let rows = |f: &Fragment| f.physical_rows.unwrap_or(0) as u64;
        let total: u64 = ds.fragments().iter().map(rows).sum();
        let mut create = Vec::new();
        // Indexes to fold, by the segments each fold merges (`OptimizeOptions`).
        let mut fold: HashMap<usize, Vec<String>> = HashMap::new();
        for w in &wanted {
            let Some(segs) = segments.get(w.name.as_str()) else {
                let due = match w.kind {
                    Kind::Zone => total >= ZONE_ROWS,
                    Kind::BTree if w.name == ID_INDEX => {
                        total >= ID_INDEX_MIN_ROWS || ds.fragments().len() >= UNINDEXED_FRAGMENTS
                    }
                    Kind::BTree => total >= 1,
                };
                if due {
                    create.push(w);
                }
                continue;
            };
            let covered = |id: u64| {
                segs.iter().any(|s| {
                    s.fragment_bitmap
                        .as_ref()
                        .is_some_and(|b| b.contains(id as u32))
                })
            };
            // Fragments past the last one covered are appended rows; the others had a column
            // rewritten (computed cells), which withdraws the fragment from its indexes.
            let last = segs
                .iter()
                .filter_map(|s| s.fragment_bitmap.as_ref().and_then(|b| b.max()))
                .max()
                .map_or(0, u64::from);
            let (mut indexed, mut appended, mut rewritten) = (0u64, 0u64, 0u64);
            let mut unindexed_fragments = 0;
            for f in ds.fragments().iter() {
                if covered(f.id) {
                    indexed += rows(f);
                } else {
                    unindexed_fragments += 1;
                    if f.id > last {
                        appended += rows(f);
                    } else {
                        rewritten += rows(f);
                    }
                }
            }
            let unindexed = appended + rewritten;
            // Merging rows into an index costs a pass over it, so a full merge waits until the
            // rows outside its largest segment are a quarter of that segment's: amortized,
            // each row is merged in O(1) times. Until then new rows get delta segments, and
            // past `DELTAS` the deltas merge. A BTREE gets a delta every few fragments, so no
            // commit scans more than a few; a zone map every `ZONE_ROWS` appended rows. A
            // fragment cells trickle into is withdrawn again by each commit, so rewritten
            // fragments wait for a quarter of the indexed rows before a zone map takes them.
            let base = segs
                .iter()
                .map(|s| {
                    let b = s.fragment_bitmap.as_ref();
                    ds.fragments()
                        .iter()
                        .filter(|f| b.is_some_and(|b| b.contains(f.id as u32)))
                        .map(rows)
                        .sum::<u64>()
                })
                .max()
                .unwrap_or(0);
            let (min_rows, due) = match w.kind {
                Kind::BTree => (
                    ID_INDEX_MIN_ROWS,
                    unindexed_fragments >= UNINDEXED_FRAGMENTS,
                ),
                Kind::Zone => (
                    ZONE_ROWS,
                    appended >= ZONE_ROWS || rewritten >= ZONE_ROWS.max(indexed / 4),
                ),
            };
            let full = unindexed + indexed - base >= min_rows.max(base / 4);
            let options = if full && (due || matches!(w.kind, Kind::BTree)) {
                Some(segs.len())
            } else if segs.len() > DELTAS {
                Some(segs.len() - 1)
            } else if due {
                Some(0)
            } else {
                None
            };
            if let Some(merged) = options {
                fold.entry(merged).or_default().push(w.name.clone());
            }
        }
        let removed: Vec<IndexMetadata> = segments
            .iter()
            .filter(|(name, _)| !names.contains(*name))
            .flat_map(|(_, segs)| segs.iter().map(|s| (*s).clone()))
            .collect();
        if !create.is_empty() || !removed.is_empty() {
            let zone = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap)
                .with_params(&serde_json::json!({"use_seeds": false}));
            let btree = ScalarIndexParams::default();
            let mut new_indices = Vec::new();
            for w in &create {
                let (kind, params) = match w.kind {
                    Kind::BTree => (IndexType::BTree, &btree),
                    Kind::Zone => (IndexType::ZoneMap, &zone),
                };
                let meta = CreateIndexBuilder::new(&mut ds, &[w.column.as_str()], kind, params)
                    .name(w.name.clone())
                    .execute_uncommitted()
                    .await
                    .map_err(lerr)?;
                new_indices.push(meta);
            }
            let tx = Transaction::new(
                ds.version().version,
                Operation::CreateIndex {
                    new_indices,
                    removed_indices: removed,
                },
                None,
            );
            ds = lance::dataset::CommitBuilder::new(Arc::new(ds))
                .execute(tx)
                .await
                .map_err(lerr)?;
        }
        for (merged, names) in fold {
            let options = OptimizeOptions::new()
                .num_indices_to_merge(Some(merged))
                .index_names(names);
            ds.optimize_indices(&options).await.map_err(lerr)?;
        }
        self.committed(table, &ds);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::Store;
    use arrow::array::{Array, AsArray};
    use arrow::array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray,
    };
    use arrow::datatypes::Int64Type;
    use futures::TryStreamExt;

    use super::*;
    use crate::tables::CellWrite;
    use crate::tables::columns::{SystemColumns, with_system_columns};

    /// Rows `from..to` of job `job`: `x` the row number, `s` its decimal, `f` a tenth of it,
    /// `b` its parity, `l` a list and `file` a file column (both left without an index).
    fn rows(from: u64, to: u64, job: &str) -> RecordBatch {
        let n: Vec<i64> = (from as i64..to as i64).collect();
        let file = Field::new("file", DataType::Utf8, true)
            .with_metadata([("fg.blob".to_string(), "1".to_string())].into());
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("f", DataType::Float64, true),
            Field::new("b", DataType::Boolean, true),
            Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ),
            file,
        ]));
        let user = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(n.clone())) as ArrayRef,
                Arc::new(StringArray::from_iter_values(
                    n.iter().map(|i| i.to_string()),
                )),
                Arc::new(Float64Array::from_iter_values(
                    n.iter().map(|i| *i as f64 / 10.0),
                )),
                Arc::new(BooleanArray::from_iter(n.iter().map(|i| Some(i % 2 == 0)))),
                Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                    n.iter().map(|i| Some(vec![Some(*i)])),
                )),
                Arc::new(StringArray::from_iter_values(n.iter().map(|_| "ab12"))),
            ],
        )
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: (from..to).map(|i| format!("r{i}")).collect(),
                positions: (from..to).map(|i| vec![i]).collect(),
                job: Some(job.into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    }

    async fn tables() -> (fg_testing::TempStore, Tables) {
        let tmp = fg_testing::TempStore::new();
        let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
            .await
            .unwrap();
        (tmp, Tables::new(store))
    }

    async fn names(t: &Tables, table: &str) -> Vec<String> {
        let ds = t.latest(table).await.unwrap().unwrap();
        let mut n: Vec<String> = ds
            .load_indices()
            .await
            .unwrap()
            .iter()
            .map(|i| i.name.clone())
            .collect();
        n.sort();
        n.dedup();
        n
    }

    /// The segments of index `name` of `table`, by uuid.
    async fn segments(t: &Tables, table: &str, name: &str) -> Vec<String> {
        let ds = t.latest(table).await.unwrap().unwrap();
        let mut ids: Vec<String> = ds
            .load_indices()
            .await
            .unwrap()
            .iter()
            .filter(|i| i.name == name)
            .map(|i| i.uuid.to_string())
            .collect();
        ids.sort();
        ids
    }

    /// Fragments of `table` that index `name` does not cover.
    async fn unindexed(t: &Tables, table: &str, name: &str) -> usize {
        let ds = t.latest(table).await.unwrap().unwrap();
        let idx = ds.load_indices().await.unwrap();
        let covered = |id: u64| {
            idx.iter()
                .filter(|i| i.name == name)
                .any(|i| i.fragment_bitmap.as_ref().unwrap().contains(id as u32))
        };
        ds.fragments().iter().filter(|f| !covered(f.id)).count()
    }

    /// `filter`'s `_id`s, read with the indexes and with a full scan.
    async fn both_ways(t: &Tables, table: &str, filter: &str) -> (Vec<String>, Vec<String>) {
        let ds = t.latest(table).await.unwrap().unwrap();
        let mut out = Vec::new();
        for use_index in [true, false] {
            let mut sc = ds.scan();
            sc.project(&["_id"]).unwrap();
            sc.filter(filter).unwrap();
            sc.use_scalar_index(use_index);
            let batches: Vec<RecordBatch> = sc
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut ids: Vec<String> = batches
                .iter()
                .flat_map(|b| {
                    let a = b.column(0).as_string::<i32>();
                    (0..a.len())
                        .map(|i| a.value(i).to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            ids.sort();
            out.push(ids);
        }
        (out.remove(0), out.remove(0))
    }

    #[tokio::test]
    async fn every_scalar_column_gets_a_zone_map_folded_as_rows_arrive() {
        let (_tmp, t) = tables().await;
        let n = ZONE_ROWS;
        t.append_rows("t", vec![rows(0, n - 10, "job-a")])
            .await
            .unwrap();
        assert_eq!(
            names(&t, "t").await,
            [ID_INDEX],
            "a small table's columns are scanned"
        );
        t.append_rows("t", vec![rows(n - 10, n, "job-a")])
            .await
            .unwrap();
        assert_eq!(
            names(&t, "t").await,
            [
                ID_INDEX,
                "__fg_zone__call",
                "__fg_zone__job",
                "__fg_zone__parent",
                "__fg_zone_b",
                "__fg_zone_f",
                "__fg_zone_s",
                "__fg_zone_x"
            ],
            "no zone map on _id (its BTREE), _pos, lists or file columns"
        );
        t.append_rows("t", vec![rows(n, n + 100, "job-b")])
            .await
            .unwrap();
        assert_eq!(unindexed(&t, "t", "__fg_zone_x").await, 1, "folded later");
        t.append_rows("t", vec![rows(n + 100, 2 * n, "job-b")])
            .await
            .unwrap();
        assert_eq!(unindexed(&t, "t", "__fg_zone_x").await, 0);
        let (indexed, scanned) = both_ways(&t, "t", "_job = 'job-b' AND x < 65600").await;
        assert_eq!(indexed.len(), 64);
        assert_eq!(indexed, scanned);
    }

    #[tokio::test]
    async fn small_commits_get_id_index_deltas_that_lookups_search() {
        let (_tmp, t) = tables().await;
        for k in 0..40 {
            t.upsert_rows("t", vec![rows(10 * k, 10 * k + 10, "job-a")])
                .await
                .unwrap();
            assert!(
                unindexed(&t, "t", ID_INDEX).await < UNINDEXED_FRAGMENTS,
                "a commit scans a bounded number of fragments"
            );
        }
        let ds = t.latest("t").await.unwrap().unwrap();
        let segments = ds.load_indices_by_name(ID_INDEX).await.unwrap().len();
        assert!((2..=DELTAS + 1).contains(&segments), "{segments} segments");
        // Rows in the first segment and in the last delta are found and replaced.
        for id in [3, 395] {
            t.upsert_rows("t", vec![rows(id, id + 1, "job-b")])
                .await
                .unwrap();
        }
        let (indexed, scanned) = both_ways(&t, "t", "_id IN ('r3', 'r395')").await;
        assert_eq!(indexed, ["r3", "r395"]);
        assert_eq!(indexed, scanned);
    }

    #[tokio::test]
    async fn appended_rows_get_zone_map_deltas_until_a_quarter_of_its_rows() {
        let (_tmp, t) = tables().await;
        let z = ZONE_ROWS;
        t.append_rows("t", vec![rows(0, 5 * z, "job-a")])
            .await
            .unwrap();
        let base = segments(&t, "t", "__fg_zone_x").await;
        t.append_rows("t", vec![rows(5 * z, 6 * z, "job-b")])
            .await
            .unwrap();
        let now = segments(&t, "t", "__fg_zone_x").await;
        assert_eq!(now.len(), 2, "a delta, the base left as it is");
        assert!(now.contains(&base[0]));
        assert_eq!(unindexed(&t, "t", "__fg_zone_x").await, 0);
        for filter in [
            "x >= 327600 AND x < 327700",
            "x >= 393100 AND x < 393200",
            "x = 5",
        ] {
            let (indexed, scanned) = both_ways(&t, "t", filter).await;
            assert!(!indexed.is_empty());
            assert_eq!(indexed, scanned, "{filter}");
        }
        t.append_rows("t", vec![rows(6 * z, 7 * z, "job-b")])
            .await
            .unwrap();
        assert_eq!(segments(&t, "t", "__fg_zone_x").await.len(), 1, "merged");
    }

    #[tokio::test]
    async fn rewritten_cells_read_the_same_with_and_without_zone_maps() {
        let (_tmp, t) = tables().await;
        t.append_rows("t", vec![rows(0, 6 * ZONE_ROWS, "job-a")])
            .await
            .unwrap();
        assert!(names(&t, "t").await.contains(&"__fg_zone_x".to_string()));
        for value in [7, 1_000_000] {
            let ids: Vec<String> = (0..5).map(|i| format!("r{i}")).collect();
            let batch = RecordBatch::try_from_iter([
                ("_id", Arc::new(StringArray::from(ids)) as ArrayRef),
                ("x", Arc::new(Int64Array::from(vec![value; 5])) as ArrayRef),
            ])
            .unwrap();
            t.write_cells("t", vec![CellWrite { batch }]).await.unwrap();
            assert_eq!(
                unindexed(&t, "t", "__fg_zone_x").await,
                1,
                "a rewritten fragment waits for a quarter of the table before its fold"
            );
            for filter in ["x = 7", "x = 1000000", "x = 3", "x BETWEEN 2 AND 9"] {
                let (indexed, scanned) = both_ways(&t, "t", filter).await;
                assert_eq!(indexed, scanned, "{filter} after writing {value}");
            }
        }
        let (now, _) = both_ways(&t, "t", "x = 1000000").await;
        assert_eq!(now.len(), 5);
    }

    #[tokio::test]
    async fn compacted_fragments_are_folded_into_the_zone_maps_again() {
        let (_tmp, t) = tables().await;
        t.append_rows("t", vec![rows(0, ZONE_ROWS, "job-a")])
            .await
            .unwrap();
        for i in 0..8 {
            let from = ZONE_ROWS + i * 10_000;
            t.append_rows("t", vec![rows(from, from + 10_000, "job-b")])
                .await
                .unwrap();
        }
        assert_eq!(unindexed(&t, "t", "__fg_zone_x").await, 1);
        t.compact("t", crate::tables::Compaction::Merge)
            .await
            .unwrap();
        let (indexed, scanned) = both_ways(&t, "t", "x BETWEEN 70000 AND 70009").await;
        assert_eq!((indexed.len(), &indexed), (10, &scanned));
        t.maintain_indexes("t").await.unwrap();
        assert_eq!(unindexed(&t, "t", "__fg_zone_x").await, 0);
        let (indexed, scanned) = both_ways(&t, "t", "x BETWEEN 70000 AND 70009").await;
        assert_eq!((indexed.len(), &indexed), (10, &scanned));
    }

    #[tokio::test]
    async fn index_columns_get_a_btree_and_bad_ones_fail() {
        let (_tmp, t) = tables().await;
        t.append_rows("t", vec![rows(0, ZONE_ROWS, "job-a")])
            .await
            .unwrap();
        t.set_index("t", &["s".into()], Some(&[])).await.unwrap();
        let n = names(&t, "t").await;
        assert!(n.contains(&"__fg_btree_s".to_string()), "{n:?}");
        assert!(
            !n.contains(&"__fg_zone_s".to_string()),
            "one index per column: {n:?}"
        );
        let (indexed, scanned) = both_ways(&t, "t", "s = '4321'").await;
        assert_eq!(indexed, ["r4321"]);
        assert_eq!(indexed, scanned);

        for bad in ["l", "file", "nope", "__fg_key"] {
            let e = t
                .set_index("t", &[bad.into()], Some(&[]))
                .await
                .unwrap_err();
            assert!(matches!(e, Error::Definition(_)), "{bad}: {e}");
        }
        // A column the table's rows may still bring waits for them.
        t.set_index("t", &["later".into()], None).await.unwrap();
        assert!(
            !names(&t, "t")
                .await
                .iter()
                .any(|n| n.starts_with(BTREE_PREFIX))
        );
        assert!(names(&t, "t").await.contains(&"__fg_zone_s".to_string()));
    }

    #[tokio::test]
    async fn a_table_created_after_its_index_list_gets_its_btree() {
        let (_tmp, t) = tables().await;
        t.set_index("t", &["x".into()], None).await.unwrap();
        t.append_rows("t", vec![rows(0, 10, "job-a")])
            .await
            .unwrap();
        assert_eq!(names(&t, "t").await, ["__fg_btree_x"]);
        // Another process, which never saw the list, keeps the BTREE.
        let other = Tables::new(t.store().clone());
        other
            .append_rows("t", vec![rows(10, 20, "job-a")])
            .await
            .unwrap();
        assert_eq!(names(&other, "t").await, ["__fg_btree_x"]);
    }
}

tokio::task_local! {
    static DEFER_UPKEEP: bool;
}

/// Run `f` with the index upkeep of its commits left to the task `Tables::defer_upkeep`
/// started (a job's commit logs: their job's end waits for it, `Tables::upkept`).
pub async fn defer_upkeep_in<F: std::future::Future>(f: F) -> F::Output {
    DEFER_UPKEEP.scope(true, f).await
}

fn unpend(pending: &mut std::collections::BTreeMap<String, usize>, table: &str, n: usize) {
    if let Some(c) = pending.get_mut(table) {
        *c = c.saturating_sub(n);
        if *c == 0 {
            pending.remove(table);
        }
    }
}
