//! The writes one commit of a table consists of, and how they become Lance versions. Node
//! runtimes apply them directly in test mode; on a cluster they travel in commit logs and
//! the coordinator applies them.

use std::collections::HashMap;

use crate::tables::{Prepared, Tables};
use arrow::array::RecordBatch;
use arrow::compute::concat_batches;
use fg_core::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub enum Write {
    /// Rows with system columns, replacing rows with the same `_id`.
    Upsert(RecordBatch),
    /// Rows known to be new (cache entries, system records).
    Append(RecordBatch),
    /// Rows replacing rows with the same `_id` only where `__fg_hash` differs (views).
    Sync(RecordBatch),
    /// Computed cells of existing rows: `_id` plus column(s).
    Cells(RecordBatch),
    /// Rows to delete (a Lance predicate).
    Delete(String),
    /// A view kept as position references: its runs and where they point.
    Refs {
        runs: RecordBatch,
        target: crate::tables::RefTarget,
    },
    /// Rows already written as files by the node runtime; committing them is one manifest
    /// commit (`Tables::commit_prepared`).
    Prepared(Box<Prepared>),
}

/// Bytes of a batch's rows: not the spare capacity of its buffers, nor the parts of them
/// that other slices hold.
pub fn batch_bytes(b: &RecordBatch) -> usize {
    b.columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

/// The computed columns a set of writes fills (each write's `cell_columns`), or `None`
/// when one of them writes rows.
pub fn cell_columns(each: impl IntoIterator<Item = Option<Vec<String>>>) -> Option<Vec<String>> {
    let mut out: Vec<String> = Vec::new();
    for cs in each {
        for c in cs? {
            if !out.contains(&c) {
                out.push(c);
            }
        }
    }
    Some(out)
}

impl Write {
    /// `Some`: the computed columns whose cells it writes, and nothing else; `None`: rows.
    pub fn cell_columns(&self) -> Option<Vec<String>> {
        match self {
            Write::Cells(b) => Some(
                b.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .filter(|n| !n.starts_with('_'))
                    .collect(),
            ),
            Write::Prepared(p) => p.cells().map(<[String]>::to_vec),
            _ => None,
        }
    }

    pub fn bytes(&self) -> usize {
        match self {
            Write::Upsert(b)
            | Write::Append(b)
            | Write::Sync(b)
            | Write::Cells(b)
            | Write::Refs { runs: b, .. } => batch_bytes(b),
            Write::Delete(p) => p.len(),
            Write::Prepared(_) => 0,
        }
    }

    pub fn rows(&self) -> u64 {
        match self {
            Write::Upsert(b) | Write::Append(b) | Write::Sync(b) | Write::Cells(b) => {
                b.num_rows() as u64
            }
            Write::Delete(_) | Write::Refs { .. } => 0,
            Write::Prepared(p) => p.rows(),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Write::Upsert(_) => "upsert",
            Write::Append(_) => "append",
            Write::Sync(_) => "sync",
            Write::Cells(_) => "cells",
            Write::Delete(_) => "delete",
            Write::Refs { .. } => "refs",
            Write::Prepared(_) => "prepared",
        }
    }

    pub fn batch(&self) -> Option<&RecordBatch> {
        match self {
            Write::Upsert(b)
            | Write::Append(b)
            | Write::Sync(b)
            | Write::Cells(b)
            | Write::Refs { runs: b, .. } => Some(b),
            Write::Delete(_) | Write::Prepared(_) => None,
        }
    }

    /// Rebuild a write from its kind and contents (a log entry).
    pub fn from_parts(
        kind: &str,
        batch: Option<RecordBatch>,
        predicate: Option<String>,
    ) -> Result<Write> {
        let need = |b: Option<RecordBatch>| {
            b.ok_or_else(|| Error::Protocol(format!("a {kind} write needs rows")))
        };
        Ok(match kind {
            "upsert" => Write::Upsert(need(batch)?),
            "append" => Write::Append(need(batch)?),
            "sync" => Write::Sync(need(batch)?),
            "cells" => Write::Cells(need(batch)?),
            "refs" => Write::Refs {
                runs: need(batch)?,
                target: predicate
                    .as_deref()
                    .and_then(|t| serde_json::from_str(t).ok())
                    .ok_or_else(|| Error::Protocol("a refs write needs its target".into()))?,
            },
            "delete" => Write::Delete(
                predicate.ok_or_else(|| Error::Protocol("a delete needs a predicate".into()))?,
            ),
            other => return Err(Error::Protocol(format!("unknown write kind {other:?}"))),
        })
    }
}

/// What applying a table's writes produced.
pub struct Applied {
    /// The Lance version of the last write, `None` when nothing changed.
    pub version: Option<u64>,
    pub rows: u64,
    /// `Some`: only these computed columns' cells were written (input identities of the
    /// table's other columns do not change).
    pub columns: Option<Vec<String>>,
}

/// How the rows of `Upsert` writes relate to the table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rows {
    /// They may already be there (a retry, a moved lease): merge by `_id`.
    MayExist,
    /// None of them should be there (a table new to the job, no work done twice): append,
    /// failing on a row of the job with the same `_id` at another position.
    New,
}

/// Which commits of a commit log's build add rows: their Lance transactions carry, for each
/// log whose writes they hold, its node and sequence number, the log entries and the
/// commit's index among the commits of those writes (`marks_property`). A second build of
/// the log (its coordinator died in the middle of the first) skips the ones made already.
/// Every other write is idempotent and runs again.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Mark {
    pub node: String,
    pub seq: u64,
    /// The log entries of these writes.
    pub entries: Vec<usize>,
}

/// `(entry, commit)` of one log a table holds already, and the version each made.
pub type Done = HashMap<(usize, usize), u64>;

const MARKS: &str = "fg.built";
/// A write found stale this many times in a row warns, and again at 10 and 100 times as many.
const STALE_WARN: u32 = 10;

/// The transaction properties of one commit holding the writes of `marks`, each at its
/// commit index.
pub fn marks_property<'a>(
    marks: impl IntoIterator<Item = (&'a Mark, usize)>,
) -> HashMap<String, String> {
    let marks: Vec<(&Mark, usize)> = marks.into_iter().collect();
    let json = serde_json::to_string(&marks).expect("plain values");
    HashMap::from([(MARKS.to_string(), json)])
}

/// The `(entry, commit)` of the build of log `seq` of `node` that `table` holds already,
/// with their versions. A node sends its next log only once its last one is built, so the
/// walk back over the table's versions stops at a commit of an earlier log of the same node.
pub async fn built_marks(tables: &Tables, table: &str, node: &str, seq: u64) -> Result<Done> {
    let mut done = HashMap::new();
    tables
        .properties_back(table, |version, props| {
            let Some(marks) = props
                .get(MARKS)
                .and_then(|m| serde_json::from_str::<Vec<(Mark, usize)>>(m).ok())
            else {
                return true;
            };
            let mut earlier = false;
            for (m, c) in marks.into_iter().filter(|(m, _)| m.node == node) {
                if m.seq == seq {
                    done.extend(m.entries.iter().map(|&e| ((e, c), version)));
                }
                earlier |= m.seq < seq;
            }
            !earlier
        })
        .await?;
    Ok(done)
}

impl Mark {
    /// The version commit `c` of these writes made, if `done` holds it. The first build may
    /// have grouped the entries otherwise (another verdict of the fence): any of them
    /// holding it means its rows are in.
    pub fn done(&self, done: &Done, c: usize) -> Option<u64> {
        self.entries
            .iter()
            .find_map(|&e| done.get(&(e, c)).copied())
    }
}

/// Coalesce consecutive writes of one kind and schema into one Lance write each, in order.
/// Cells of rows written earlier in the same writes join those rows before anything is
/// written, so they cost no lookup.
pub async fn apply(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
    rows_are: Rows,
    mark: Option<(&Mark, &Done)>,
) -> Result<Applied> {
    let rows: u64 = writes.iter().map(Write::rows).sum();
    let columns = cell_columns(writes.iter().map(Write::cell_columns));
    let mut groups = group(writes)?.into_iter().enumerate().peekable();
    let mut version = None;
    while let Some((c, g)) = groups.next() {
        // Cells of other columns after each other commit together (`Tables::write_cells`).
        let g = match g {
            Write::Cells(b) => {
                let mut cells = vec![b];
                while let Some((_, Write::Cells(_))) = groups.peek() {
                    let Some((_, Write::Cells(b))) = groups.next() else {
                        unreachable!("peeked cells")
                    };
                    cells.push(b);
                }
                Commit::Cells(cells)
            }
            g => Commit::One(g),
        };
        if let Some(v) = mark
            .filter(|_| matches!(g, Commit::One(Write::Prepared(_) | Write::Append(_))))
            .and_then(|(m, done)| m.done(done, c))
        {
            version = Some(v);
            continue;
        }
        let v = match g {
            Commit::One(Write::Prepared(mut p)) => {
                if let Some((m, _)) = mark {
                    p.set_properties(marks_property([(m, c)]));
                }
                Some(tables.commit_prepared(table, *p).await?)
            }
            // Another commit to the table since this one read it: nothing was written, so
            // it commits again on the latest version (every write here is idempotent).
            g => {
                let (mut tries, mut warn_at) = (0u32, STALE_WARN);
                loop {
                    let props = mark.map(|(m, _)| marks_property([(m, c)]));
                    match commit(tables, table, &g, rows_are, props).await {
                        Err(e) if crate::tables::is_stale(&e) => {
                            tries += 1;
                            if tries == warn_at {
                                warn_at = warn_at.saturating_mul(10);
                                tracing::warn!(%table, write = g.kind(), "a write found stale {tries} times in a row: {e}");
                            }
                        }
                        r => break r?,
                    }
                }
            }
        };
        if v.is_some() {
            version = v;
        }
    }
    Ok(Applied {
        version,
        rows,
        columns,
    })
}

/// What one Lance commit of `apply` writes.
enum Commit {
    One(Write),
    /// Consecutive writes of cells.
    Cells(Vec<RecordBatch>),
}

impl Commit {
    fn kind(&self) -> &'static str {
        match self {
            Commit::One(w) => w.kind(),
            Commit::Cells(_) => "cells",
        }
    }
}

/// Commit one write that is not prepared.
async fn commit(
    tables: &Tables,
    table: &str,
    c: &Commit,
    rows_are: Rows,
    properties: Option<HashMap<String, String>>,
) -> Result<Option<u64>> {
    let w = match c {
        Commit::One(w) => w,
        Commit::Cells(cells) => {
            let writes = cells
                .iter()
                .map(|b| crate::tables::CellWrite { batch: b.clone() })
                .collect();
            return tables.write_cells(table, writes).await;
        }
    };
    match w {
        Write::Append(b) if let Some(p) = properties => {
            tables.append_rows_with(table, vec![b.clone()], p).await
        }
        Write::Upsert(b) if rows_are == Rows::New => {
            tables.append_new_rows(table, vec![b.clone()]).await
        }
        Write::Upsert(b) => tables.upsert_rows(table, vec![b.clone()]).await,
        Write::Append(b) => tables.append_rows(table, vec![b.clone()]).await,
        Write::Sync(b) => tables.sync_rows(table, vec![b.clone()]).await,
        Write::Delete(p) => tables.delete(table, p).await,
        Write::Refs { runs, target } => {
            Ok(Some(tables.write_refs(table, runs.clone(), target).await?))
        }
        Write::Cells(_) => unreachable!("cells commit as `Commit::Cells`"),
        Write::Prepared(_) => unreachable!("prepared writes commit once"),
    }
}

/// Consecutive writes of one kind and schema joined, and cells of rows an earlier write
/// carries folded into those rows, in order.
fn group(writes: Vec<Write>) -> Result<Vec<Write>> {
    let mut targets = cell_targets(&writes);
    let mut groups: Vec<Group> = Vec::new();
    // Where each write of rows went: its group and part.
    let mut placed: Vec<Option<(usize, usize)>> = vec![None; writes.len()];
    for (i, w) in writes.into_iter().enumerate() {
        let w = match w {
            Write::Cells(c) => match fold_cells(&mut groups, &placed, c, targets[i].take())? {
                Some(rest) => Write::Cells(rest),
                None => continue,
            },
            w => w,
        };
        let (kind, b) = match w {
            Write::Upsert(b) => (Kind::Upsert, b),
            Write::Append(b) => (Kind::Append, b),
            Write::Sync(b) => (Kind::Sync, b),
            Write::Cells(b) => (Kind::Cells, b),
            w => {
                groups.push(Group::Other(w));
                continue;
            }
        };
        // Cells of other columns commute: chunks computing several columns of a table
        // (cells of `y`, of `z`, of `y` again) give one write per column.
        let joins = |g: &Group| matches!(g, Group::Batches { kind: k, schema, open: true, .. } if *k == kind && *schema == b.schema());
        let same = match kind {
            Kind::Cells => groups
                .iter()
                .enumerate()
                .rev()
                .take_while(|(_, g)| {
                    matches!(
                        g,
                        Group::Batches {
                            kind: Kind::Cells,
                            ..
                        }
                    )
                })
                .find(|(_, g)| joins(g))
                .map(|(j, _)| j),
            _ => groups.len().checked_sub(1).filter(|&j| joins(&groups[j])),
        };
        let g = match same {
            Some(j) => j,
            None => {
                groups.push(Group::Batches {
                    kind,
                    schema: b.schema(),
                    parts: vec![],
                    open: true,
                });
                groups.len() - 1
            }
        };
        let Group::Batches { parts, .. } = &mut groups[g] else {
            unreachable!("rows join a group of batches")
        };
        parts.push(b);
        if matches!(kind, Kind::Upsert | Kind::Append) {
            placed[i] = Some((g, parts.len() - 1));
        }
    }
    groups.into_iter().map(Group::finish).collect()
}

/// Per cell of a write of cells, the write of rows and the row it goes into.
type Targets = Vec<Option<(usize, usize)>>;

/// For each write of cells addressed by `_id`, per cell the latest earlier write of rows
/// (upsert or append) holding that `_id`, and the row in it. The `_id`s are indexed once,
/// only when some cells need them.
fn cell_targets(writes: &[Write]) -> Vec<Option<Targets>> {
    use arrow::array::{Array, StringArray};
    fn ids(b: &RecordBatch) -> Option<&StringArray> {
        b.column_by_name("_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
    }
    let mut targets = Vec::with_capacity(writes.len());
    let mut at: HashMap<&str, (usize, usize)> = HashMap::new();
    let mut indexed = 0;
    for (i, w) in writes.iter().enumerate() {
        let cells = match w {
            Write::Cells(c) if c.column_by_name(crate::tables::ROWADDR_COLUMN).is_none() => c,
            _ => {
                targets.push(None);
                continue;
            }
        };
        let Some(cell_ids) = ids(cells) else {
            targets.push(None);
            continue;
        };
        for (j, w) in writes.iter().enumerate().take(i).skip(indexed) {
            if let Write::Upsert(b) | Write::Append(b) = w
                && let Some(row_ids) = ids(b)
            {
                for r in 0..row_ids.len() {
                    at.insert(row_ids.value(r), (j, r));
                }
            }
        }
        indexed = i;
        targets.push(Some(
            (0..cell_ids.len())
                .map(|k| at.get(cell_ids.value(k)).copied())
                .collect(),
        ));
    }
    targets
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Upsert,
    Append,
    Sync,
    Cells,
}

/// Writes being joined: their batches are concatenated once, when the group is complete.
enum Group {
    Batches {
        kind: Kind,
        /// The schema of the writes the group joins.
        schema: arrow::datatypes::SchemaRef,
        parts: Vec<RecordBatch>,
        /// No cells were folded into its rows, so later writes of its schema join it.
        open: bool,
    },
    Other(Write),
}

impl Group {
    fn finish(self) -> Result<Write> {
        let (kind, parts) = match self {
            Group::Batches { kind, parts, .. } => (kind, parts),
            Group::Other(w) => return Ok(w),
        };
        let b = concat_aligned(parts)?;
        Ok(match kind {
            Kind::Upsert => Write::Upsert(b),
            Kind::Append => Write::Append(b),
            Kind::Sync => Write::Sync(b),
            Kind::Cells => Write::Cells(b),
        })
    }
}

/// The parts as one batch; a column some parts lack (cells folded into others) is null in
/// their rows.
fn concat_aligned(mut parts: Vec<RecordBatch>) -> Result<RecordBatch> {
    if parts.len() == 1 {
        return Ok(parts.pop().unwrap());
    }
    let first = parts[0].schema();
    let mut fields: Vec<arrow::datatypes::FieldRef> = first.fields().iter().cloned().collect();
    for p in &parts[1..] {
        for f in p.schema().fields() {
            if !fields.iter().any(|x| x.name() == f.name()) {
                fields.push(f.clone());
            }
        }
    }
    let schema = std::sync::Arc::new(arrow::datatypes::Schema::new_with_metadata(
        fields,
        first.metadata().clone(),
    ));
    let aligned: Vec<RecordBatch> = parts
        .iter()
        .map(|p| {
            let columns = schema
                .fields()
                .iter()
                .map(|f| {
                    p.column_by_name(f.name()).cloned().unwrap_or_else(|| {
                        arrow::array::new_null_array(f.data_type(), p.num_rows())
                    })
                })
                .collect();
            RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)
        })
        .collect::<Result<_>>()?;
    concat_batches(&schema, &aligned).map_err(Error::storage)
}

/// Appends of cache entries and system records up to this size travel in the log as rows,
/// and the coordinator writes their files: a log then costs its node one PUT for them.
const INLINE_BYTES: usize = 64 << 10;

/// The writes of one table as a node runtime logs them: consecutive writes joined and cells
/// of rows an earlier write carries folded into them (as `apply` does), then appends and
/// cells written as files (`Write::Prepared`), so the log carries no rows for them, except
/// small appends to `cache:<op>` and `fg.*` tables. Each prepared write comes with the
/// write it was prepared from, to prepare it again on a newer version if the coordinator
/// finds it stale.
pub async fn prepare(
    tables: &Tables,
    table: &str,
    writes: Vec<Write>,
) -> Result<Vec<(Write, Option<Write>)>> {
    let system = table.starts_with("cache:") || table.starts_with("fg.");
    // Small appends to a system table go in the log as rows: no version to open.
    let inline =
        |w: &Write| matches!(w, Write::Append(b) if system && batch_bytes(b) <= INLINE_BYTES);
    let writes = group(writes)?;
    if writes.iter().all(inline) {
        return Ok(writes.into_iter().map(|w| (w, None)).collect());
    }
    // The version writes are prepared on: the one held here (a stale one makes the commit
    // stale, and they are prepared again on the latest). An op cache not held here does
    // not exist yet (a job's plan carries the caches it reads): the commit creates it.
    let cache = table.starts_with("cache:");
    let ds = match cache && !tables.holds(table) {
        true => None,
        false => tables.for_writes(table).await?,
    };
    let mut out = Vec::new();
    // Cells the coordinator writes as rows (a widened type, rows
    // this log writes too) go after the run of cells they are in: a column added before a
    // prepared write of the same version would make that write stale.
    let mut after: Vec<(Write, Option<Write>)> = Vec::new();
    // Cells of other columns of the same rows go in one file: one transaction commits them
    // (Lance replaces one set of fields per transaction).
    let files: Files = ds.as_ref().map(column_files).unwrap_or_default();
    let writes = match &ds {
        Some(ds) => located(ds, writes).await?,
        None => writes,
    };
    let groups = join_same_rows(writes, &files)?;
    // A write that adds columns commits as a Lance `Merge`, which no other write prepared
    // on the same version survives: the node prepares it only when it is the table's one
    // write here; else the coordinator adds the columns after the prepared writes.
    let stored: Option<std::collections::HashSet<String>> = ds
        .as_ref()
        .map(|ds| ds.schema().fields.iter().map(|f| f.name.clone()).collect());
    let alone = groups.len() == 1;
    // Each write is prepared on the same version: all at once.
    let prepared = futures::future::try_join_all(groups.iter().map(|w| async {
        Ok::<_, Error>(match w {
            Write::Append(b) if system && batch_bytes(b) <= INLINE_BYTES => (None, None),
            Write::Append(b) => (
                match &ds {
                    Some(ds) => {
                        tables
                            .prepare_append_at(table, ds.clone(), std::slice::from_ref(b))
                            .await?
                    }
                    None if cache => {
                        tables
                            .prepare_create(table, std::slice::from_ref(b))
                            .await?
                    }
                    None => {
                        tables
                            .prepare_append(table, std::slice::from_ref(b))
                            .await?
                    }
                },
                None,
            ),
            Write::Cells(b) if !alone && adds_a_column(stored.as_ref(), b) => (None, None),
            Write::Cells(b) => match match &ds {
                Some(ds) => tables.prepare_cells_at(table, ds, b).await?,
                None => None,
            } {
                Some((p, rest)) => (Some(p), rest),
                None => (None, None),
            },
            _ => (None, None),
        })
    }))
    .await?;
    for (w, (prepared, rest)) in groups.into_iter().zip(prepared) {
        if !matches!(w, Write::Cells(_)) {
            out.append(&mut after);
        }
        match (prepared, &w) {
            (Some(p), _) => out.push((Write::Prepared(Box::new(p)), Some(w))),
            (None, Write::Cells(_)) => after.push((w, None)),
            (None, _) => out.push((w, None)),
        }
        // Cells of rows the log writes too: the coordinator joins them once it built those.
        if let Some(rest) = rest {
            after.push((Write::Cells(rest), None));
        }
    }
    out.append(&mut after);
    Ok(out)
}

/// Cells of rows not located yet (no row addresses: rows written in the same job) with the
/// addresses of their rows in `ds`, found with one lookup for all of them: located, cells
/// of other ops of the same rows join into one file (`join_same_rows`). Cells of a row `ds`
/// lacks stay as they are.
async fn located(ds: &lance::Dataset, writes: Vec<Write>) -> Result<Vec<Write>> {
    use crate::tables::ROWADDR_COLUMN;
    use arrow::array::{Array, AsArray, UInt64Array};
    let unlocated = |w: &Write| {
        matches!(w, Write::Cells(b) if b.column_by_name("_id").is_some()
            && b.column_by_name(ROWADDR_COLUMN).is_none())
    };
    if writes.iter().filter(|w| unlocated(w)).count() < 2 {
        return Ok(writes);
    }
    let mut ids: Vec<String> = Vec::new();
    for w in writes.iter().filter(|w| unlocated(w)) {
        let Write::Cells(b) = w else { continue };
        let col = b.column_by_name("_id").unwrap().as_string::<i32>();
        ids.extend((0..col.len()).map(|i| col.value(i).to_string()));
    }
    ids.sort_unstable();
    ids.dedup();
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let found = Tables::id_addresses(ds, &refs).await?;
    Ok(writes
        .into_iter()
        .map(|w| match w {
            Write::Cells(b) if unlocated(&Write::Cells(b.clone())) => {
                let col = b.column_by_name("_id").unwrap().as_string::<i32>();
                let addrs: Option<Vec<u64>> = (0..col.len())
                    .map(|i| found.get(col.value(i)).copied())
                    .collect();
                let Some(addrs) = addrs else {
                    return Write::Cells(b);
                };
                let mut fields: Vec<arrow::datatypes::FieldRef> =
                    b.schema().fields().iter().cloned().collect();
                fields.push(std::sync::Arc::new(arrow::datatypes::Field::new(
                    ROWADDR_COLUMN,
                    arrow::datatypes::DataType::UInt64,
                    true,
                )));
                let mut columns = b.columns().to_vec();
                columns.push(std::sync::Arc::new(UInt64Array::from(addrs)) as _);
                let schema = std::sync::Arc::new(arrow::datatypes::Schema::new_with_metadata(
                    fields,
                    b.schema().metadata().clone(),
                ));
                match RecordBatch::try_new(schema, columns) {
                    Ok(located) => Write::Cells(located),
                    Err(_) => Write::Cells(b),
                }
            }
            w => w,
        })
        .collect())
}

/// Per fragment of `ds`, the column sets of its data files.
fn column_files(ds: &lance::Dataset) -> Files {
    ds.manifest()
        .fragments
        .iter()
        .map(|f| {
            let sets = f
                .files
                .iter()
                .map(|d| {
                    d.fields
                        .iter()
                        .filter_map(|id| ds.schema().field_by_id(*id).map(|f| f.name.clone()))
                        .collect()
                })
                .collect();
            (f.id, sets)
        })
        .collect()
}

type Files = std::collections::HashMap<u64, Vec<std::collections::BTreeSet<String>>>;

/// Cells writes of the same rows in the same order (equal `_id` and row addresses) whose
/// columns together are, in each fragment they touch, all held or all new (`files`), joined
/// side by side: one file, one transaction. Other writes as they are.
fn join_same_rows(writes: Vec<Write>, files: &Files) -> Result<Vec<Write>> {
    use std::collections::BTreeSet;
    let is_row = |n: &str| n == "_id" || n == crate::tables::ROWADDR_COLUMN;
    let cols = |b: &RecordBatch| -> BTreeSet<String> {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !is_row(n))
            .collect()
    };
    let rows_of = |b: &RecordBatch| {
        ["_id", crate::tables::ROWADDR_COLUMN].map(|c| b.column_by_name(c).cloned())
    };
    // Whether Lance takes a file of `all` in every fragment `b` touches.
    let fits = |b: &RecordBatch, all: &BTreeSet<String>| -> bool {
        // Rows not located yet: columns no fragment holds are a new file wherever they are.
        let Some(addr) = b.column_by_name(crate::tables::ROWADDR_COLUMN) else {
            return files
                .values()
                .flatten()
                .flatten()
                .all(|held| !all.contains(held));
        };
        let Some(addr) = addr.as_any().downcast_ref::<arrow::array::UInt64Array>() else {
            return false;
        };
        let frags: BTreeSet<u64> = addr.iter().flatten().map(|a| a >> 32).collect();
        frags.iter().all(|f| {
            // Lance replaces fields a fragment holds (wherever they are) or adds a file
            // for fields it lacks, not a mix of both.
            files.get(f).is_some_and(|sets| {
                let held: BTreeSet<&String> = sets.iter().flatten().collect();
                all.iter().all(|c| held.contains(c)) || all.iter().all(|c| !held.contains(c))
            })
        })
    };
    // Each output: the writes it holds (one, or cells of one rows joined).
    let mut out: Vec<Vec<Write>> = Vec::with_capacity(writes.len());
    for w in writes {
        let found = match &w {
            Write::Cells(b) if b.column_by_name("_id").is_some() => {
                let (c, key) = (cols(b), rows_of(b));
                out.iter().position(|o| match &o[..] {
                    [Write::Cells(f), ..] if rows_of(f) == key => {
                        let mut have: BTreeSet<String> = BTreeSet::new();
                        for x in o {
                            if let Write::Cells(x) = x {
                                have.extend(cols(x));
                            }
                        }
                        have.is_disjoint(&c) && {
                            have.extend(c.iter().cloned());
                            fits(f, &have)
                        }
                    }
                    _ => false,
                })
            }
            _ => None,
        };
        match found {
            Some(i) => out[i].push(w),
            None => out.push(vec![w]),
        }
    }
    let mut joined = Vec::with_capacity(out.len());
    for o in out {
        let mut all: BTreeSet<String> = BTreeSet::new();
        for x in &o {
            if let Write::Cells(x) = x {
                all.extend(cols(x));
            }
        }
        let whole = matches!(&o[..], [Write::Cells(_), _, ..]);
        if !whole {
            joined.extend(o);
            continue;
        }
        let mut it = o.into_iter();
        let Some(Write::Cells(first)) = it.next() else {
            unreachable!("joined cells")
        };
        let mut fields: Vec<arrow::datatypes::FieldRef> =
            first.schema().fields().iter().cloned().collect();
        let mut columns = first.columns().to_vec();
        for w in it {
            let Write::Cells(b) = w else {
                unreachable!("joined cells")
            };
            for (f, c) in b.schema().fields().iter().zip(b.columns()) {
                if !is_row(f.name()) {
                    fields.push(f.clone());
                    columns.push(c.clone());
                }
            }
        }
        let schema =
            arrow::datatypes::Schema::new(fields).with_metadata(first.schema().metadata().clone());
        joined.push(Write::Cells(
            RecordBatch::try_new(std::sync::Arc::new(schema), columns).map_err(Error::storage)?,
        ));
    }
    Ok(joined)
}

fn adds_a_column(stored: Option<&std::collections::HashSet<String>>, cells: &RecordBatch) -> bool {
    stored.is_some_and(|s| {
        cells.schema().fields().iter().any(|f| {
            f.name() != "_id" && f.name() != crate::tables::ROWADDR_COLUMN && !s.contains(f.name())
        })
    })
}

/// Put the cells of rows that earlier writes carry (`targets`, from `cell_targets`) into
/// those rows, which `placed` locates in `groups`; the cells of other rows come back
/// (`None`: none left).
fn fold_cells(
    groups: &mut [Group],
    placed: &[Option<(usize, usize)>],
    cells: RecordBatch,
    targets: Option<Targets>,
) -> Result<Option<RecordBatch>> {
    let Some(targets) = targets else {
        return Ok(Some(cells));
    };
    // Per write of rows, the cells it takes: (cell, row).
    let mut by_write: std::collections::BTreeMap<usize, Vec<(usize, usize)>> = Default::default();
    for (k, t) in targets.iter().enumerate() {
        if let Some((w, r)) = t {
            by_write.entry(*w).or_default().push((k, *r));
        }
    }
    for (w, pairs) in by_write.iter().rev() {
        let (g, p) = placed[*w].expect("a write of rows has a place");
        let Group::Batches { parts, open, .. } = &mut groups[g] else {
            unreachable!("rows are in a group of batches")
        };
        if fold_into(&mut parts[p], &cells, pairs)? {
            *open = false;
        } else {
            return Ok(Some(cells));
        }
    }
    if targets.iter().all(Option::is_some) {
        return Ok(None);
    }
    let keep: arrow::array::BooleanArray = targets.iter().map(|t| Some(t.is_none())).collect();
    Ok(Some(
        arrow::compute::filter_record_batch(&cells, &keep).map_err(Error::storage)?,
    ))
}

/// Put cells into rows (`pairs`: cell, row; a later cell of a row wins). `false`: a cell's
/// column has another type in these rows, so the cells stay a write of their own.
fn fold_into(
    rows: &mut RecordBatch,
    cells: &RecordBatch,
    pairs: &[(usize, usize)],
) -> Result<bool> {
    use arrow::array::{Array, new_null_array};
    // For each row of `rows`, the cell row that sets it.
    let mut from: Vec<Option<usize>> = vec![None; rows.num_rows()];
    for &(k, r) in pairs {
        from[r] = Some(k);
    }
    let mut fields: Vec<arrow::datatypes::FieldRef> =
        rows.schema().fields().iter().cloned().collect();
    let mut columns: Vec<arrow::array::ArrayRef> = rows.columns().to_vec();
    for (f, cell) in cells.schema().fields().iter().zip(cells.columns()) {
        if f.name() == "_id" {
            continue;
        }
        let base = match fields.iter().position(|x| x.name() == f.name()) {
            Some(k) if columns[k].data_type() == cell.data_type() => k,
            Some(_) => return Ok(false),
            None => {
                fields.push(f.clone());
                columns.push(new_null_array(cell.data_type(), rows.num_rows()));
                columns.len() - 1
            }
        };
        let sources: [&dyn Array; 2] = [columns[base].as_ref(), cell.as_ref()];
        let picks: Vec<(usize, usize)> = from
            .iter()
            .enumerate()
            .map(|(i, f)| f.map_or((0, i), |j| (1, j)))
            .collect();
        columns[base] = arrow::compute::interleave(&sources, &picks).map_err(Error::storage)?;
    }
    let schema = std::sync::Arc::new(arrow::datatypes::Schema::new_with_metadata(
        fields,
        rows.schema().metadata().clone(),
    ));
    *rows = RecordBatch::try_new(schema, columns).map_err(Error::storage)?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn batch(cols: &[(&str, Vec<&str>)], ints: &[(&str, Vec<i64>)]) -> RecordBatch {
        let mut fields = Vec::new();
        let mut arrays: Vec<arrow::array::ArrayRef> = Vec::new();
        for (n, v) in cols {
            fields.push(Field::new(*n, DataType::Utf8, true));
            arrays.push(Arc::new(StringArray::from(v.clone())));
        }
        for (n, v) in ints {
            fields.push(Field::new(*n, DataType::Int64, true));
            arrays.push(Arc::new(Int64Array::from(v.clone())));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn ints(b: &RecordBatch, column: &str) -> Vec<Option<i64>> {
        let c = b.column_by_name(column).unwrap();
        c.as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    #[test]
    fn cells_of_rows_written_in_the_same_commit_join_them() {
        let rows = || {
            Write::Upsert(batch(
                &[("_id", vec!["a", "b", "c"])],
                &[("x", vec![1, 2, 3])],
            ))
        };
        let cells = || {
            Write::Cells(batch(
                &[("_id", vec!["c", "z", "a"])],
                &[("y", vec![30, 99, 10])],
            ))
        };
        let groups = group(vec![rows(), cells()]).unwrap();
        let [Write::Upsert(joined), Write::Cells(rest)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(joined, "y"), [Some(10), None, Some(30)]);
        assert_eq!(rest.num_rows(), 1);
        let only = Write::Cells(batch(&[("_id", vec!["b"])], &[("y", vec![20])]));
        let groups = group(vec![rows(), only]).unwrap();
        let [Write::Upsert(joined)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(joined, "y"), [None, Some(20), None]);
    }

    #[test]
    fn rows_join_in_one_batch_and_cells_of_some_leave_the_others_null() {
        let rows = |id: &str, x: i64| Write::Append(batch(&[("_id", vec![id])], &[("x", vec![x])]));
        let cells = Write::Cells(batch(&[("_id", vec!["b"])], &[("y", vec![20])]));
        let groups = group(vec![rows("a", 1), rows("b", 2), cells, rows("c", 3)]).unwrap();
        let [Write::Append(first), Write::Append(after)] = &groups[..] else {
            panic!()
        };
        assert_eq!(ints(first, "x"), [Some(1), Some(2)]);
        assert_eq!(ints(first, "y"), [None, Some(20)]);
        assert_eq!(ints(after, "x"), [Some(3)]);
    }

    #[test]
    fn cells_trailing_many_writes_of_rows_join_the_latest_row_of_their_id() {
        let rows = |i: usize, x: i64| {
            let id = format!("r{i}");
            Write::Upsert(batch(&[("_id", vec![id.as_str()])], &[("x", vec![x])]))
        };
        let mut writes: Vec<Write> = (0..100).map(|i| rows(i, i as i64)).collect();
        // `r3` again, later: its cell goes to this row, not the first one.
        writes.push(rows(3, 300));
        writes.push(Write::Cells(batch(
            &[("_id", vec!["r0", "r3", "r99", "zz"])],
            &[("y", vec![1, 2, 3, 4])],
        )));
        let groups = group(writes).unwrap();
        let [Write::Upsert(joined), Write::Cells(rest)] = &groups[..] else {
            panic!()
        };
        let (x, y) = (ints(joined, "x"), ints(joined, "y"));
        let y_of = |x0: i64| y[x.iter().position(|v| *v == Some(x0)).unwrap()];
        assert_eq!(
            (y_of(0), y_of(3), y_of(300), y_of(99)),
            (Some(1), None, Some(2), Some(3))
        );
        assert_eq!(rest.num_rows(), 1);
    }

    #[tokio::test]
    async fn cells_of_new_columns_one_after_another_are_one_commit() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::Store::open(
            dir.path().join("s").to_str().unwrap(),
            &dir.path().join("c"),
        )
        .await
        .unwrap();
        let tables = Tables::new(store);
        let ids = vec!["a".to_string(), "b".to_string()];
        let rows = crate::tables::with_system_columns(
            crate::tables::SystemColumns {
                ids: ids.clone(),
                positions: vec![vec![0], vec![1]],
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &batch(&[], &[("x", vec![1, 2])]),
        )
        .unwrap();
        let v0 = tables.append_rows("t", vec![rows]).await.unwrap().unwrap();
        let y = Write::Cells(batch(&[("_id", vec!["a", "b"])], &[("y", vec![1, 2])]));
        let z = Write::Cells(batch(&[("_id", vec!["b"])], &[("z", vec![3])]));
        let applied = apply(&tables, "t", vec![y, z], Rows::MayExist, None)
            .await
            .unwrap();
        assert_eq!(applied.version, Some(v0 + 1));
    }

    #[test]
    fn interleaved_cells_of_two_columns_give_one_write_per_column() {
        let y = |id: &str| Write::Cells(batch(&[("_id", vec![id])], &[("y", vec![1])]));
        let z = |id: &str| Write::Cells(batch(&[("_id", vec![id])], &[("z", vec![2])]));
        let groups = group(vec![y("a"), z("a"), y("b"), z("b")]).unwrap();
        let rows: Vec<usize> = groups
            .iter()
            .map(|g| match g {
                Write::Cells(b) => b.num_rows(),
                _ => panic!(),
            })
            .collect();
        assert_eq!(rows, vec![2, 2]);
    }
}
