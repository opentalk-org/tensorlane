use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::{BlobStore, Store};
use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchIterator, UInt32Array, UInt64Array,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use fg_core::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::NewColumnTransform;
use lance::dataset::refs::Ref;
use lance::dataset::scanner::MaterializationStyle;
use lance::dataset::{
    MergeInsertBuilder, ProjectionRequest, WhenMatched, WhenNotMatched, WriteMode, WriteParams,
};
use lance::deps::datafusion::common::ScalarValue;
use lance::deps::datafusion::error::DataFusionError;
use lance::deps::datafusion::execution::SendableRecordBatchStream;
use lance::deps::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance::index::DatasetIndexExt;

use crate::tables::columns::ROWADDR_COLUMN;
use crate::tables::columns::null_column;
use crate::tables::indexes::ID_INDEX;
use crate::tables::schema::{
    NO_VALUES, adopt, align_to_schema, cast_unified, kind_of, unify, unify_schemas, widened,
};

mod cells;
mod read;
mod retype;
mod stores;
mod versions;
mod write;
pub use read::{index_search, warm_index};

/// Versions `Tables::latest` steps through before it lists them instead.
const STEPS: usize = 8;
/// A local store's file that changes before GC removes versions (`Tables::removing_versions`).
const GC_MARKER: &str = "_gc";
/// How `Tables::write_rows` relates rows to the table's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Rows {
    /// Replace rows with the same `_id`.
    Merge,
    /// Append, unchecked (cache entries, system records).
    Append,
    /// Append, failing on a row of the same job with the same `_id` at another position.
    New,
}

/// Rows per fragment. A computed column's commit rewrites that column in each fragment it
/// touches, so fragments are kept small enough for that to cost about the cells written
/// (retention compacts to the same size).
pub const FRAGMENT_ROWS: usize = 65_536;
/// Commits of rows to a table between two compactions of it (`Tables::appended`).
pub const COMPACT_AFTER: u32 = 64;
/// Plans of one compaction (`Tables::compact`) before it gives up to the next one.
const COMPACT_TRIES: u32 = 3;
/// Lance's row address column (`lance_core::ROW_ADDR`).
const ROW_ADDR: &str = "_rowaddr";
/// Ids per `DELETE ... IN (...)` of replaced rows.
const DELETE_CHUNK: usize = 8192;

/// What a compaction rewrites.
#[derive(Clone, Copy, Debug)]
pub enum Compaction {
    /// Small fragments, and fragments with many deleted rows.
    Merge,
    /// Also every fragment with any deleted row, so deleted values leave the store
    /// (retention).
    Purge,
}

/// Where a dataset outside the project's store is.
#[derive(Clone)]
enum Placed {
    In(Arc<Store>),
    /// Its root is not seen here: every use fails with why.
    Lost {
        uri: String,
        why: String,
    },
}

impl Placed {
    fn uri(&self) -> &str {
        match self {
            Placed::In(s) => s.uri(),
            Placed::Lost { uri, .. } => uri,
        }
    }
}

/// New values of one computed column: a batch of `_id`, the column, and its internal
/// `__fg_key_<c>` / `__fg_recipe_<c>` columns.
pub struct CellWrite {
    pub batch: RecordBatch,
}

/// Lance datasets of one project. Writes to one table are serialized here (one writer per
/// table per process); reads never block writes.
pub struct Tables {
    store: Store,
    /// Datasets kept in another store root of the project (`p.table(store=)`), by table
    /// name or `cache:<op>`; every other dataset is in `store`.
    placed: std::sync::RwLock<HashMap<String, Placed>>,
    /// The other store roots this process opened, by URI.
    others: tokio::sync::Mutex<HashMap<String, Arc<Store>>>,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per table, held by a compaction from its plan to its commit and by index maintenance:
    /// an index commit in between would preempt the compaction. Commits that change
    /// fragments already written wait for it (`after_compaction`).
    maintaining: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Set by a process whose commits must not wait for index upkeep (the coordinator):
    /// each committed table goes here, to the task that brings its indexes up to date
    /// beside the commits (`defer_upkeep`).
    /// Tables sent to the upkeep task and not yet brought up to date (`upkept`).
    pub(crate) upkeep_pending:
        tokio::sync::watch::Sender<std::collections::BTreeMap<String, usize>>,
    pub(crate) upkeep_later: Mutex<Option<tokio::sync::mpsc::UnboundedSender<String>>>,
    pub(crate) changes: crate::tables::changes::ChangeLog,
    /// The latest version of each table opened or committed so far, with the GC marker of a
    /// local store read before it was found (`latest`).
    opened: Mutex<HashMap<String, (Dataset, String)>>,
    /// The newest version of each table this process's commit logs built (`for_writes`).
    built: Mutex<HashMap<String, u64>>,
    /// Manifests a job's plan carried (`know_manifest_bytes`): table → (version, bytes).
    planned: Mutex<HashMap<String, (u64, Vec<u8>)>>,
    /// The `index=` columns of each table a job of this process defined (`set_index`).
    pub(crate) index_columns: Mutex<HashMap<String, Vec<String>>>,
    /// Per table: commits of rows since its last compaction, and whether one runs.
    compactions: Mutex<HashMap<String, (u32, bool)>>,
    /// `sizes` of each dataset, kept while its version stays the same.
    pub(crate) sizes: Mutex<HashMap<String, (u64, serde_json::Value)>>,
    /// `sample` of each table and columns asked, kept while its version stays the same.
    pub(crate) samples: Mutex<HashMap<String, (u64, serde_json::Value)>>,
    /// The catalog compaction carries coverage in (`crate::coverage::carry`), once
    /// `load_placement` gave one.
    pub(crate) catalog: std::sync::OnceLock<crate::catalog::Catalog>,
}

pub(crate) fn lerr(e: lance::Error) -> Error {
    Error::storage(e)
}

impl Tables {
    pub fn new(store: Store) -> Tables {
        Tables {
            store,
            placed: Default::default(),
            others: Default::default(),
            locks: Mutex::new(HashMap::new()),
            maintaining: Mutex::default(),
            upkeep_later: Mutex::default(),
            upkeep_pending: tokio::sync::watch::channel(Default::default()).0,
            changes: Default::default(),
            opened: Mutex::default(),
            built: Mutex::default(),
            planned: Mutex::default(),
            index_columns: Mutex::default(),
            compactions: Mutex::default(),
            sizes: Mutex::default(),
            samples: Mutex::default(),
            catalog: Default::default(),
        }
    }

    /// The latest version of an editable table, updated on every edit made through this
    /// process (`append`, `update`, `delete`).
    pub fn subscribe(&self, table: &str) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe(table)
    }

    /// Record an edit another process made (a node runtime learns the coordinator's edits).
    pub fn record_edit(
        &self,
        table: &str,
        version: u64,
        written: Vec<String>,
        deleted: Vec<String>,
    ) {
        self.changes.record(table, version, written, deleted);
    }

    /// An edit another process made, too large to record by `_id`: readers of an earlier
    /// version read the table again.
    pub fn record_reset(&self, table: &str, version: u64) {
        self.changes.reset(table, version);
    }

    /// Edits of an editable table after `version`; `None` when they are not known by `_id`
    /// (too far back, or before a reset): the reader reads the table again.
    pub fn changes_since(
        &self,
        table: &str,
        version: u64,
    ) -> Option<crate::tables::changes::Changes> {
        self.changes.since(table, version)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The files of these table versions a node opens first, held here (`Store::version_files`).
    pub fn version_files(
        &self,
        tables: &[(String, u64)],
        budget: usize,
    ) -> Vec<(String, bytes::Bytes)> {
        let uris: Vec<(String, u64)> = tables.iter().map(|(t, v)| (self.uri(t), *v)).collect();
        self.store.version_files(&uris, budget)
    }

    pub fn uri(&self, table: &str) -> String {
        if let Some(sys) = table.strip_prefix("fg.") {
            return self.store.system_uri(sys);
        }
        let placed = self.placed.read().unwrap();
        let root = placed.get(table).map_or(self.store.uri(), Placed::uri);
        match table.strip_prefix("cache:") {
            Some(op) => crate::cache_uri(root, op),
            None => crate::table_uri(root, table),
        }
    }

    pub(crate) fn maintenance(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.maintaining
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_default()
            .clone()
    }

    /// Wait for a running compaction of `table` to commit. A commit that changes fragments it
    /// rewrites (cells, deletes, replaced rows) would preempt it, and a table whose cells a
    /// job writes all along would keep every small fragment. Appends need not wait.
    async fn after_compaction(&self, table: &str) {
        drop(self.maintenance(table).lock().await);
    }

    pub(crate) fn lock(&self, table: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .unwrap()
            .entry(table.to_string())
            .or_default()
            .clone()
    }
}

/// A read of a version in table order (`crate::tables::order`).
pub(crate) struct Read<'a> {
    pub columns: Option<&'a [String]>,
    pub filter: Option<&'a str>,
    pub addressed: bool,
    pub batch_rows: usize,
}

/// A Lance transaction whose files are written and which nothing references yet. In a commit
/// log it travels as the transaction's protobuf: file references and metadata, no rows.
#[derive(Clone, Debug)]
pub struct Prepared {
    tx: lance::dataset::transaction::Transaction,
    rows: u64,
    /// Cells: the columns written (the table's other columns keep their identity).
    /// `None`: rows.
    cells: Option<Vec<String>>,
}

impl Prepared {
    pub fn rows(&self) -> u64 {
        self.rows
    }

    pub fn cells(&self) -> Option<&[String]> {
        self.cells.as_deref()
    }

    /// Properties for the commit's transaction ([`Tables::properties_back`] reads them).
    pub fn set_properties(&mut self, properties: HashMap<String, String>) {
        self.tx.transaction_properties = Some(Arc::new(properties));
    }

    /// The row count and cell columns as a JSON line, then the transaction's protobuf.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message;
        let mut out = serde_json::to_vec(&(self.rows, &self.cells)).expect("plain values");
        out.push(b'\n');
        lance::table::format::pb::Transaction::from(&self.tx)
            .encode(&mut out)
            .expect("a Vec grows");
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Prepared> {
        use prost::Message;
        let at = bytes
            .iter()
            .position(|b| *b == b'\n')
            .ok_or_else(|| Error::Storage("a prepared write without its header".into()))?;
        let (rows, cells) = serde_json::from_slice(&bytes[..at]).map_err(Error::storage)?;
        let pb = lance::table::format::pb::Transaction::decode(&bytes[at + 1..])
            .map_err(Error::storage)?;
        Ok(Prepared {
            tx: pb.try_into().map_err(lerr)?,
            rows,
            cells,
        })
    }
}

/// The GC marker of the local store at `dir` (empty before the first GC).
fn gc_marker(dir: &std::path::Path) -> String {
    std::fs::read_to_string(dir.join(GC_MARKER)).unwrap_or_default()
}

/// `ds` moved to the version with no next one; `None` after `STEPS` versions or an error.
async fn step_to_latest(mut ds: Dataset) -> Option<Dataset> {
    for _ in 0..STEPS {
        if !ds.has_successor_version().await.ok()? {
            return Some(ds);
        }
        ds = ds.checkout_version(ds.version().version + 1).await.ok()?;
    }
    None
}

fn write_params() -> WriteParams {
    WriteParams {
        data_storage_version: Some(
            crate::LANCE_FORMAT
                .parse()
                .expect("LANCE_FORMAT is a Lance file version"),
        ),
        max_rows_per_file: FRAGMENT_ROWS,
        max_rows_per_group: FRAGMENT_ROWS.min(WriteParams::default().max_rows_per_group),
        ..Default::default()
    }
}

fn take_rows(b: &RecordBatch, rows: &[u32]) -> Result<RecordBatch> {
    arrow::compute::take_record_batch(b, &UInt32Array::from(rows.to_vec())).map_err(Error::storage)
}

/// `_pos` of a row as a list of positions.
fn pos_of(b: &RecordBatch, i: usize) -> Option<Vec<u64>> {
    let p = b.column_by_name("_pos")?.as_list::<i32>();
    Some(crate::tables::columns::pos_values(p.value(i).as_ref()))
}

fn job_of(b: &RecordBatch, i: usize) -> Option<String> {
    let j = b.column_by_name("_job")?.as_string::<i32>();
    (!j.is_null(i)).then(|| j.value(i).to_string())
}

fn parent_of(b: &RecordBatch, i: usize) -> Option<String> {
    let p = b.column_by_name("_parent")?.as_string::<i32>();
    (!p.is_null(i)).then(|| p.value(i).to_string())
}

/// `_pos`, `_job` and `_parent` of a row: what tells a second row with its `_id` from
/// the same row written again.
type Origin = (Option<Vec<u64>>, Option<String>, Option<String>);

fn origin_of(b: &RecordBatch, i: usize) -> Origin {
    (pos_of(b, i), job_of(b, i), parent_of(b, i))
}

/// Two rows with one `_id` are two rows (design §3.3: a duplicate `_id` is an error) when
/// one job wrote them at different `_pos`, or two 1→N parents yielded them. The same
/// `_pos` of one job is a retry, and the same parent of another job a rerun: the later row
/// replaces the earlier one.
fn duplicate(table: &str, id: &str, a: &Origin, b: &Origin) -> Result<()> {
    let (pos_a, job_a, parent_a) = a;
    let (pos_b, job_b, parent_b) = b;
    let same_job = job_a.is_some() && job_a == job_b;
    let other_parent = parent_a.is_some() && parent_b.is_some() && parent_a != parent_b;
    if (same_job && pos_a != pos_b) || other_parent {
        return Err(Error::Definition(format!(
            "duplicate _id {id:?} in {table}"
        )));
    }
    Ok(())
}

/// The columns of `ds` that none of `schemas` has.
fn absent_columns(ds: &Dataset, schemas: impl IntoIterator<Item = SchemaRef>) -> Vec<String> {
    let schemas: Vec<SchemaRef> = schemas.into_iter().collect();
    ds.schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .filter(|n| schemas.iter().all(|s| s.field_with_name(n).is_err()))
        .collect()
}

/// One row per `_id` in a write, the later one of a retry or rerun (see [`duplicate`]).
fn dedupe_rows(table: &str, b: &RecordBatch) -> Result<RecordBatch> {
    let ids = b.column_by_name("_id").unwrap().as_string::<i32>();
    let mut last: HashMap<&str, u32> = HashMap::with_capacity(ids.len());
    for i in 0..ids.len() {
        if let Some(prev) = last.insert(ids.value(i), i as u32) {
            duplicate(
                table,
                ids.value(i),
                &origin_of(b, prev as usize),
                &origin_of(b, i),
            )?;
        }
    }
    if last.len() == ids.len() {
        return Ok(b.clone());
    }
    let mut keep: Vec<u32> = last.into_values().collect();
    keep.sort_unstable();
    take_rows(b, &keep)
}

/// A Lance commit lost to a concurrent one (another process wrote the same dataset).
pub fn is_commit_conflict(e: &Error) -> bool {
    let m = e.to_string();
    m.contains("commit conflict") || m.contains("preempted by concurrent transaction")
}

/// Whether committing a prepared write failed because the table changed since it was
/// prepared: a conflicting commit, columns another commit added first under the field ids
/// it gave its own new columns, or new columns for other fragments than the table has now
/// (rows appended, or fragments compacted, since). Prepared again on the latest version, it
/// commits.
pub fn is_stale(e: &Error) -> bool {
    is_commit_conflict(e)
        || [
            "Merge must preserve the dataset's field ids",
            "Merge operation reduced fragment count",
            "Merge operation is missing original fragments",
        ]
        .iter()
        .any(|m| e.to_string().contains(m))
}

#[cfg(test)]
mod evolution_tests;
#[cfg(test)]
mod index_tests;
#[cfg(test)]
mod layout_tests;
#[cfg(test)]
mod replace_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod upsert_tests;
