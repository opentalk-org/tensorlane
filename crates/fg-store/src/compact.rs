//! Fragment compaction, a system op (core-model §3). The live rows of small fragments are
//! rewritten into fragments of up to 2M rows, and every computed column's cell runs on them are
//! folded to one run per column and op key, newest cell per row. The new files carry their key-map
//! runs in their tails (`_id`, and the cache entries with the same cell keys), so a compacted value
//! still hits and the round's catalog swap is the whole remap. Field renames, drops and retypes
//! rewrite only the manifest; an edit's re-insert (`reinsert`) rewrites rows with their cells.

use crate::catalog::Catalog;
use crate::commit::{Change, commit};
pub use crate::lancefile::{Moves, moved, rebased};
use crate::objstore::Store;
use crate::overlay::{Columns, OverlayTable};
use crate::tables::{FileRef, write_indexed};
use crate::{Ctx, cellrun_io};
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_schema::{DataType, Field, Schema};
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use futures::future::try_join_all;
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

/// Rows per compacted fragment, at most.
pub const TARGET: usize = 2_000_000;
/// A fragment with more cell runs than this on one column is worth folding.
pub const FOLD: usize = 8;

/// The fragments a compaction wrote and the ones it replaces.
pub struct Compacted {
    pub written: Vec<FileRef>,
    pub replaced: Vec<FileId>,
}

/// Rewrites fragments `frags` of `t` at Lance version `v` (their fragment rows and cell runs) into
/// new files with ids from `ids`, fragments first, each with an index run per column of `index`
/// (the table's `index=`), so a compaction also indexes rows written before `index=` was set. The round that commits `written` retires
/// `replaced` (`RoundRecord.retired`), which makes its manifest a Lance rewrite.
pub async fn compact(
    store: &Store,
    t: TableId,
    v: u64,
    frags: &[File],
    ids: Range<u64>,
    index: &[String],
) -> Result<Compacted> {
    rewrite(store, t, v, frags, ids, index, &Reshape::Keep).await
}

/// What a rewrite of every fragment changes besides the file ids.
pub enum Reshape<'a> {
    /// Nothing: a compaction.
    Keep,
    /// Column `.0` of the rows cast to `.1`.
    Cast(&'a str, &'a DataType),
    /// The cells of these columns not carried, as they read an input that changed, and every row
    /// restamped (`__fg_h`), so chains over `t` (keyed by stamps, not values) read anew.
    Recompute(&'a [String]),
}

/// `compact`, with the rows or carried cells changed by `reshape`.
async fn rewrite(
    store: &Store,
    t: TableId,
    v: u64,
    frags: &[File],
    ids: Range<u64>,
    index: &[String],
    reshape: &Reshape<'_>,
) -> Result<Compacted> {
    let table = OverlayTable::new(store, t, Some(v), vec![], vec![], crate::overlay::PLAIN).await?;
    let mut fragments: Vec<&File> = frags.iter().filter(|f| f.id == f.fragment).collect();
    fragments.sort_by_key(|f| f.id); // `rebased` maps rows in this order
    let reads = fragments
        .iter()
        .map(|f| async { table.read(f.id, Columns::Data, None).await?.try_collect::<Vec<_>>().await });
    let batches: Vec<RecordBatch> = try_join_all(reads).await?.into_iter().flatten().collect();
    let Some(first) = batches.first() else {
        return Ok(Compacted { written: vec![], replaced: frags.iter().map(|f| f.id).collect() });
    };
    let rows = concat_batches(&first.schema(), &batches)?;
    let addr_at = rows.num_columns() - 1;
    let old: Vec<RowAddr> = rows
        .column(addr_at)
        .as_primitive::<UInt64Type>()
        .values()
        .iter()
        .map(|a| RowAddr::new(FileId(a >> 32), *a as u32))
        .collect();
    let mut data = rows.project(&(0..addr_at).collect::<Vec<_>>())?;
    if let Reshape::Recompute(_) = reshape
        && let Ok(at) = data.schema().index_of("__fg_h")
    {
        let old = data.column(at).as_fixed_size_binary().iter().map(|h| h.unwrap_or_default());
        let new = old.map(|h| Key::derive(fg_model::ids::Domain::Stamp, &[h]).0);
        let mut columns = data.columns().to_vec();
        columns[at] = Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter(new)?);
        data = RecordBatch::try_new(data.schema(), columns)?;
    }
    if let Reshape::Cast(column, to) = *reshape {
        let at = data.schema().index_of(column).ctx("widen")?;
        let mut fields: Vec<Field> = data.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
        fields[at] = fields[at].clone().with_data_type(to.clone());
        let mut columns = data.columns().to_vec();
        columns[at] = crate::schema::cast(column, &columns[at], to)?;
        data = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    }
    let mut next = ids.clone();
    let mut id = || {
        next.next().map(FileId).ok_or_else(|| Error::Invalid(format!("compaction ran out of ids {ids:?}")))
    };
    let chunks: Vec<(FileId, Range<usize>)> = (0..data.num_rows())
        .step_by(TARGET)
        .map(|s| Ok((id()?, s..(s + TARGET).min(data.num_rows()))))
        .collect::<Result<_>>()?;
    // The folded runs: per (column, op key), the committed runs oldest first.
    let mut cell_files: Vec<&File> = frags.iter().filter(|f| f.id != f.fragment).collect();
    cell_files.sort_by_key(|f| f.id.0);
    let runs = try_join_all(cell_files.into_iter().map(|f| cellrun_io::read_cached(store, f))).await?;
    let mut by_op: BTreeMap<(String, Key), Vec<CellRun>> = BTreeMap::new();
    let dropped = |c: &String| matches!(reshape, Reshape::Recompute(cs) if cs.contains(c));
    for r in runs.iter().filter(|r| !dropped(&r.column)) {
        by_op.entry((r.column.clone(), r.op_key)).or_default().push(CellRun::clone(r));
    }
    let mut cells = vec![];
    for (fragment, range) in &chunks {
        for ((column, op), runs) in &by_op {
            let picked: Vec<(u32, (usize, usize))> = range
                .clone()
                .filter_map(|i| Some(((i - range.start) as u32, cellrun_io::cell(runs, old[i], *op)?)))
                .collect();
            if !picked.is_empty() {
                cells.push((id()?, cellrun_io::gather(*fragment, column, *op, runs, &picked)?));
            }
        }
    }
    let on = |f: FileId| cells.iter().filter(|c| c.1.fragment == f).map(|c| c.1.clone()).collect::<Vec<_>>();
    let ons: Vec<Vec<CellRun>> = chunks.iter().map(|(f, _)| on(*f)).collect();
    let written = chunks
        .iter()
        .zip(&ons)
        .map(|((f, r), on)| write_indexed(store, t, *f, &data.slice(r.start, r.len()), (index, on)));
    let folded = cells.iter().map(|(id, run)| cellrun_io::write(store, t, *id, run));
    let (written, folded) = futures::try_join!(try_join_all(written), try_join_all(folded))?;
    let written = written.into_iter().chain(folded).collect();
    Ok(Compacted { written, replaced: frags.iter().map(|f| f.id).collect() })
}

/// Rewrites every live fragment of `t` in one version, one at a time, with its cells and key-map
/// runs carried (as `compact` does) and new file ids from `ids` (`widen_ids` of them); the round
/// retires every old fragment. `Cast` widens a column (the commit gives the field its wider type);
/// `Recompute` serves an input renamed in place, which reads other values under the same name:
/// every reader of `t` (keyed by its fragment ids or row stamps) and each named column recomputes.
pub async fn rewrite_all(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    reshape: &Reshape<'_>,
    ids: Range<u64>,
) -> Result<()> {
    let head = catalog.head_row(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
    let (v, files) =
        (if head.lance == 0 { head.version } else { head.lance }, catalog.files(t, head.version).await?);
    let index: Vec<String> =
        serde_json::from_str(&catalog.table_row(t).await?.index_cols).unwrap_or_default();
    let (mut written, mut retired, mut next) = (vec![], vec![], ids.start);
    for f in files.iter().filter(|f| f.id == f.fragment) {
        let group: Vec<File> = files.iter().filter(|g| g.fragment == f.id).cloned().collect();
        let n = need(&group);
        let done = rewrite(store, t, v, &group, next..next + n, &index, reshape).await?;
        next += n;
        written.extend(done.written);
        retired.extend(done.replaced.into_iter().map(|r| (t, r)));
    }
    if next > ids.end {
        return Err(Error::Invalid(format!("a rewrite took ids up to {next}, past {ids:?}")));
    }
    let change = Change { table: t, files: written, deletes: vec![], job: None };
    crate::commit::commit_with(
        store,
        catalog,
        &[change],
        crate::catalog::RoundRecord { retired, ..Default::default() },
    )
    .await
}

/// The file ids `rewrite_all` of `t` takes: per fragment, one per `TARGET` rows and one per cell run.
pub async fn widen_ids(catalog: &Catalog, t: TableId) -> Result<u64> {
    let Some(head) = catalog.head(t).await? else { return Ok(0) };
    Ok(need(&catalog.files(t, head).await?))
}

fn need(files: &[File]) -> u64 {
    files.iter().map(|f| if f.id == f.fragment { f.rows.div_ceil(TARGET as u64).max(1) } else { 1 }).sum()
}

/// Rows per compacted fragment once the manifest holds more than `BIG_MANIFEST` bytes.
pub const TARGET_BIG: usize = 4_000_000;
const BIG_MANIFEST: u64 = 200_000;
/// The bytes of files one compaction reads, at most (a single fragment may exceed it).
pub const BUDGET: u64 = 256 << 20;

/// The compactions worth running over a table's live `files` whose manifest has `manifest` bytes:
/// fragments in order, grouped up to the row target and `BUDGET` bytes of their files (data and
/// cell runs); a group of one only when its runs need folding (`worth`).
pub fn plan(files: &[File], manifest: u64) -> Vec<Vec<FileId>> {
    let target = if manifest > BIG_MANIFEST { TARGET_BIG } else { TARGET } as u64;
    let of = |id: FileId| files.iter().filter(move |f| f.fragment == id);
    let mut groups = vec![];
    let mut keep = |group: Vec<FileId>| {
        let fold = || worth(&of(group[0]).cloned().collect::<Vec<_>>());
        if group.len() > 1 || (group.len() == 1 && fold()) {
            groups.push(group);
        }
    };
    let (mut group, mut rows, mut bytes) = (vec![], 0, 0);
    for f in files.iter().filter(|f| f.id == f.fragment) {
        let size: u64 = of(f.id).map(|f| f.size).sum();
        if !group.is_empty() && (rows + f.rows > target || bytes + size > BUDGET) {
            keep(std::mem::take(&mut group));
            (rows, bytes) = (0, 0);
        }
        group.push(f.id);
        (rows, bytes) = (rows + f.rows, bytes + size);
    }
    if !group.is_empty() {
        keep(group);
    }
    groups
}

/// Whether the fragment whose files are `files` is worth compacting: too many runs on a column.
pub fn worth(files: &[File]) -> bool {
    let mut per: BTreeMap<&str, usize> = BTreeMap::new();
    files.iter().filter_map(|f| f.column_name.as_deref()).for_each(|c| *per.entry(c).or_default() += 1);
    per.values().any(|n| *n > FOLD)
}

#[cfg(test)]
#[path = "tests/compact.rs"]
mod tests;

/// Renames field `old` of `t` to `new`, or drops it (`None`), in a manifest over Lance version
/// `lance`; returns its Lance version for the round's `Advance.lance`. Data files are untouched:
/// Lance maps fields by id.
pub async fn rename_field(
    store: &Store,
    t: TableId,
    lance: u64,
    old: &str,
    new: Option<&str>,
) -> Result<u64> {
    let m = store.manifest(t, lance).await?;
    let mut schema = m.schema.clone();
    let id = schema.field_id(old).map_err(|_| Error::NotFound(format!("column {old}")))?;
    match new {
        Some(new) if schema.field(new).is_some() => {
            return Err(Error::Invalid(format!("column {new} exists")));
        }
        Some(new) => schema.mut_field_by_id(id).expect("found by name").name = new.to_owned(),
        None => {
            let kept: Vec<&str> =
                schema.fields.iter().map(|f| f.name.as_str()).filter(|n| *n != old).collect();
            schema = schema.project(&kept).ctx("schema")?;
        }
    }
    let op = lance::dataset::transaction::Operation::Project { schema, preserves_nullability: true };
    let base = object_store::path::Path::from(store.table_path(t));
    Ok(crate::stage::put_manifest(
        store,
        &base,
        lance::dataset::transaction::Transaction::new(m.version, op, None),
        Some(&m),
        None,
        &[],
    )
    .await?
    .version)
}

/// Gives column `column` of `t` at Lance version `lance`, whose values are all null (stored as
/// `Null`), the type `to` (with its metadata, such as a codec tag): the old field leaves the schema
/// and a new one takes its place, read as null in the existing fragments (Lance's all-null column,
/// metadata only). Returns the new Lance version.
pub async fn retype(
    store: &Store,
    t: TableId,
    lance: u64,
    column: &str,
    to: &arrow_schema::Field,
) -> Result<u64> {
    let m = store.manifest(t, lance).await?;
    let at = m.schema.fields.iter().position(|f| f.name == column);
    let at = at.ok_or_else(|| Error::NotFound(format!("column {column}")))?;
    if m.schema.fields[at].data_type() != arrow_schema::DataType::Null {
        return Err(Error::Invalid(format!(
            "column {column} holds values; only an all-null column is retyped"
        )));
    }
    let kept: Vec<&str> = m.schema.fields.iter().map(|f| f.name.as_str()).filter(|n| *n != column).collect();
    let new = arrow_schema::Schema::new(vec![to.clone().with_name(column).with_nullable(true)]);
    let mut schema = m.schema.project(&kept).ctx("schema")?.merge(&new).ctx("schema")?;
    schema.try_set_field_id(Some(m.max_field_id())).ctx("schema")?;
    let field = schema.fields.pop().expect("the merged field comes last");
    schema.fields.insert(at, field);
    let op = lance::dataset::transaction::Operation::Project { schema, preserves_nullability: true };
    let base = object_store::path::Path::from(store.table_path(t));
    let tx = lance::dataset::transaction::Transaction::new(m.version, op, None);
    Ok(crate::stage::put_manifest(store, &base, tx, Some(&m), None, &[]).await?.version)
}

/// Moves one cell of `column` from the deleted row `from` to row `to` of the re-inserted rows.
#[derive(Clone, Debug)]
pub struct Carry {
    pub from: RowAddr,
    pub to: u32,
    pub column: String,
}

/// Deletes `delete` and re-inserts `rows` as a new fragment, with the carried cells as one run per
/// column on it, in one version. `ids` are file ids to use.
#[derive(Clone, Debug)]
pub struct Reinsert {
    pub table: TableId,
    pub delete: Vec<RowAddr>,
    pub rows: RecordBatch,
    pub carry: Vec<Carry>,
    pub ids: Range<u64>,
    /// The table's `index=` columns: the fragment carries their runs.
    pub index: Vec<String>,
}

/// Returns the written files: the fragment, then one cell run per carried column.
pub async fn reinsert(store: &Store, catalog: &Catalog, e: Reinsert) -> Result<Vec<FileRef>> {
    let (t, delete) = (e.table, e.delete.clone());
    let written = reinsert_files(store, catalog, e).await?;
    let change = Change { table: t, files: written.clone(), deletes: delete, job: None };
    commit(store, catalog, &[change]).await?;
    Ok(written)
}

/// `reinsert`'s files, uncommitted. The carried cells are read in one parallel step, only the
/// entries carried; the fragment and the runs are then written in parallel.
pub async fn reinsert_files(store: &Store, catalog: &Catalog, e: Reinsert) -> Result<Vec<FileRef>> {
    let t = e.table;
    let mut ids = e.ids.clone().map(FileId);
    let mut next = || ids.next().ok_or_else(|| Error::Invalid("re-insert: out of file ids".into()));
    let fragment = next()?;
    let (recipes, files) = match (e.carry.is_empty(), catalog.head(t).await?) {
        (false, Some(head)) => futures::try_join!(catalog.recipes(t), catalog.files(t, head))?,
        _ => Default::default(), // nothing carried, or a new table
    };
    let mut columns: BTreeMap<&str, Vec<&Carry>> = BTreeMap::new();
    for c in &e.carry {
        columns.entry(&c.column).or_default().push(c);
    }
    let mut reads = vec![];
    for (column, carry) in &columns {
        let recipe = recipes.iter().find(|r| r.column_name == *column);
        let op_key = recipe.ok_or_else(|| Error::Invalid(format!("no recipe for {column}")))?.op_key;
        let on = |f: &&File| {
            f.column_name.as_deref() == Some(*column) && f.op_key == Some(op_key) && f.id != f.fragment
        };
        for f in files.iter().filter(on) {
            let offsets: Vec<u32> =
                carry.iter().filter(|c| c.from.file() == f.fragment).map(|c| c.from.offset()).collect();
            if !offsets.is_empty() {
                reads.push(async move {
                    Ok::<_, Error>((*column, cellrun_io::read_at(store, f, &offsets).await?))
                });
            }
        }
    }
    let read: Vec<(&str, CellRun)> = try_join_all(reads).await?;
    let mut gathered = vec![];
    for (column, mut carry) in columns {
        let runs: Vec<CellRun> = read.iter().filter(|r| r.0 == column).map(|r| r.1.clone()).collect();
        let op_key = runs.first().map(|r| r.op_key);
        carry.sort_by_key(|c| c.to);
        let picked = carry.iter().filter_map(|c| Some((c.to, cellrun_io::cell(&runs, c.from, op_key?)?)));
        let picked: Vec<_> = picked.collect();
        if let (Some(op_key), false) = (op_key, picked.is_empty()) {
            gathered.push((next()?, cellrun_io::gather(fragment, column, op_key, &runs, &picked)?));
        }
    }
    let writes = gathered.iter().map(|(id, run)| cellrun_io::write(store, t, *id, run));
    let cells: Vec<CellRun> = gathered.iter().map(|g| g.1.clone()).collect();
    let data = write_indexed(store, t, fragment, &e.rows, (&e.index, &cells));
    let (data, runs) = futures::try_join!(data, try_join_all(writes))?;
    Ok(std::iter::once(data).chain(runs).collect())
}
