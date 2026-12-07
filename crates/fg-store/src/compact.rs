//! Fragment compaction, cell-run folding, metadata schema renames/retypes, and row re-insert.

use crate::catalog::Catalog;
use crate::commit::{Change, commit};
pub use crate::lancefile::{Moves, moved, rebased};
use crate::objstore::Store;
use crate::overlay::{Columns, OverlayTable};
use crate::tables::{FileRef, write_indexed};
use crate::{Ctx, cellrun_io};
use arrow_array::{RecordBatch, cast::AsArray, types::UInt64Type};
use arrow_schema::{DataType, Field, Schema};
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Key, RowAddr, TableId};
use fg_model::record::File;
use fg_model::{Error, Result};
use futures::{TryStreamExt, future::try_join_all};
use lance::dataset::transaction::{Operation, Transaction};
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

pub const TARGET: usize = 2_000_000;
pub const FOLD: usize = 8;
pub const TARGET_BIG: usize = 4_000_000;
const BIG_MANIFEST: u64 = 200_000;
pub const BUDGET: u64 = 256 << 20;
const TIER: u64 = 8;

pub struct Compacted {
    pub written: Vec<FileRef>,
    pub replaced: Vec<FileId>,
}
pub enum Reshape<'a> {
    Keep,
    Cast(&'a str, &'a DataType),
    Recompute(&'a [String]),
}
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
async fn rewrite(
    s: &Store,
    t: TableId,
    v: u64,
    frags: &[File],
    ids: Range<u64>,
    index: &[String],
    reshape: &Reshape<'_>,
) -> Result<Compacted> {
    let tbl = OverlayTable::new(s, t, Some(v), vec![], vec![], crate::overlay::PLAIN).await?;
    let mut fs: Vec<&File> = frags.iter().filter(|f| f.id == f.fragment).collect();
    fs.sort_by_key(|f| f.id);
    let rds =
        fs.iter().map(|f| async { tbl.read(f.id, Columns::Data, None).await?.try_collect::<Vec<_>>().await });
    let batches: Vec<RecordBatch> = try_join_all(rds).await?.into_iter().flatten().collect();
    let Some(first) = batches.first() else {
        return Ok(Compacted { written: vec![], replaced: frags.iter().map(|f| f.id).collect() });
    };
    let rows = concat_batches(&first.schema(), &batches)?;
    let at = rows.num_columns() - 1;
    let vals = rows.column(at).as_primitive::<UInt64Type>().values();
    let old: Vec<RowAddr> = vals.iter().map(|a| RowAddr::new(FileId(a >> 32), *a as u32)).collect();
    let mut data = rows.project(&(0..at).collect::<Vec<_>>())?;
    if let Reshape::Recompute(_) = reshape
        && let Ok(i) = data.schema().index_of("__fg_h")
    {
        let it = data.column(i).as_fixed_size_binary().iter();
        let new = it.map(|h| Key::derive(fg_model::ids::Domain::Stamp, &[h.unwrap_or_default()]).0);
        let mut cols = data.columns().to_vec();
        cols[i] = Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter(new)?);
        data = RecordBatch::try_new(data.schema(), cols)?;
    }
    if let Reshape::Cast(col, to) = *reshape {
        let i = data.schema().index_of(col).ctx("widen")?;
        let mut fields: Vec<Field> = data.schema().fields().iter().map(|f| f.as_ref().clone()).collect();
        fields[i] = fields[i].clone().with_data_type(to.clone());
        let mut cols = data.columns().to_vec();
        cols[i] = crate::schema::cast(col, &cols[i], to)?;
        data = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?;
    }
    let mut next = ids.clone();
    let mut id = || {
        next.next().map(FileId).ok_or_else(|| Error::Invalid(format!("compaction ran out of ids {ids:?}")))
    };
    let n = data.num_rows();
    let chunks: Vec<_> =
        (0..n).step_by(TARGET).map(|p| Ok((id()?, p..(p + TARGET).min(n)))).collect::<Result<_>>()?;
    let mut cf: Vec<&File> = frags.iter().filter(|f| f.id != f.fragment).collect();
    cf.sort_by_key(|f| f.id.0);
    let runs = try_join_all(cf.into_iter().map(|f| cellrun_io::read_cached(s, f))).await?;
    let mut by_op: BTreeMap<(String, Key), Vec<CellRun>> = BTreeMap::new();
    let drop = |c: &String| matches!(reshape, Reshape::Recompute(cs) if cs.contains(c));
    for r in runs.iter().filter(|r| !drop(&r.column)) {
        by_op.entry((r.column.clone(), r.op_key)).or_default().push(CellRun::clone(r));
    }
    let mut cells = vec![];
    for (frag, range) in &chunks {
        for ((col, op), rs) in &by_op {
            let pick = |i: usize| Some(((i - range.start) as u32, cellrun_io::cell(rs, old[i], *op)?));
            let picked: Vec<_> = range.clone().filter_map(pick).collect();
            if !picked.is_empty() {
                cells.push((id()?, cellrun_io::gather(*frag, col, *op, rs, &picked)?));
            }
        }
    }
    let on = |f: FileId| cells.iter().filter(|c| c.1.fragment == f).map(|c| c.1.clone()).collect::<Vec<_>>();
    let ons: Vec<_> = chunks.iter().map(|(f, _)| on(*f)).collect();
    let wr = chunks
        .iter()
        .zip(&ons)
        .map(|((f, r), on)| write_indexed(s, t, *f, &data.slice(r.start, r.len()), (index, on)));
    let fl = cells.iter().map(|(id, run)| cellrun_io::write(s, t, *id, run));
    let (wr, fl) = futures::try_join!(try_join_all(wr), try_join_all(fl))?;
    Ok(Compacted {
        written: wr.into_iter().chain(fl).collect(),
        replaced: frags.iter().map(|f| f.id).collect(),
    })
}
pub async fn rewrite_all(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    reshape: &Reshape<'_>,
    ids: impl AsyncFnOnce(u64) -> Result<Range<u64>>,
) -> Result<()> {
    let Some(h) = catalog.head_row(t).await? else { return Ok(()) };
    let (v, fs) = (if h.lance == 0 { h.version } else { h.lance }, catalog.files(t, h.version).await?);
    let idx: Vec<String> = serde_json::from_str(&catalog.table_row(t).await?.index_cols).unwrap_or_default();
    let (mut written, mut retired, mut next) = (vec![], vec![], ids(need(&fs)).await?.start);
    for f in fs.iter().filter(|f| f.id == f.fragment) {
        let grp: Vec<File> = fs.iter().filter(|g| g.fragment == f.id).cloned().collect();
        let n = need(&grp);
        let done = rewrite(store, t, v, &grp, next..next + n, &idx, reshape).await?;
        next += n;
        written.extend(done.written);
        retired.extend(done.replaced.into_iter().map(|r| (t, r)));
    }
    let ch = Change { table: t, files: written, deletes: vec![], job: None };
    let rec = crate::catalog::RoundRecord { retired, ..Default::default() };
    crate::commit::commit_with(store, catalog, &[ch], rec).await
}
fn need(fs: &[File]) -> u64 {
    fs.iter().map(|f| if f.id == f.fragment { f.rows.div_ceil(TARGET as u64).max(1) } else { 1 }).sum()
}
pub fn plan(files: &[File], manifest: u64) -> Vec<Vec<FileId>> {
    let target = if manifest > BIG_MANIFEST { TARGET_BIG } else { TARGET } as u64;
    let of = |id: FileId| files.iter().filter(move |f| f.fragment == id);
    let mut groups = vec![];
    let mut keep = |g: Vec<FileId>| {
        if g.len() > 1 || (g.len() == 1 && worth(&of(g[0]).cloned().collect::<Vec<_>>())) {
            groups.push(g);
        }
    };
    let mut tiers: BTreeMap<u32, Vec<&File>> = BTreeMap::new();
    for f in files.iter().filter(|f| f.id == f.fragment) {
        tiers.entry(f.rows.max(1).ilog(TIER)).or_default().push(f);
    }
    for frags in tiers.into_values() {
        let (mut grp, mut rows, mut bytes) = (vec![], 0, 0);
        for f in frags {
            let sz: u64 = of(f.id).map(|f| f.size).sum();
            if !grp.is_empty() && (rows + f.rows > target || bytes + sz > BUDGET) {
                keep(std::mem::take(&mut grp));
                (rows, bytes) = (0, 0);
            }
            grp.push(f.id);
            (rows, bytes) = (rows + f.rows, bytes + sz);
        }
        if !grp.is_empty() {
            keep(grp);
        }
    }
    groups
}
pub fn worth(files: &[File]) -> bool {
    let mut per: BTreeMap<&str, usize> = BTreeMap::new();
    files.iter().filter_map(|f| f.column_name.as_deref()).for_each(|c| *per.entry(c).or_default() += 1);
    per.values().any(|n| *n > FOLD)
}
async fn commit_op(s: &Store, t: TableId, m: &lance::table::format::Manifest, op: Operation) -> Result<u64> {
    let base = object_store::path::Path::from(s.table_path(t));
    let tx = Transaction::new(m.version, op, None);
    Ok(crate::stage::put_manifest(s, &base, tx, Some(m), None, &[]).await?.version)
}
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
    commit_op(store, t, &m, Operation::Project { schema, preserves_nullability: true }).await
}
pub async fn retype(store: &Store, t: TableId, lance: u64, column: &str, to: &Field) -> Result<u64> {
    let m = store.manifest(t, lance).await?;
    let at = m.schema.fields.iter().position(|f| f.name == column);
    let at = at.ok_or_else(|| Error::NotFound(format!("column {column}")))?;
    if m.schema.fields[at].data_type() != DataType::Null {
        return Err(Error::Invalid(format!(
            "column {column} holds values; only an all-null column is retyped"
        )));
    }
    let kept: Vec<&str> = m.schema.fields.iter().map(|f| f.name.as_str()).filter(|n| *n != column).collect();
    let new = Schema::new(vec![to.clone().with_name(column).with_nullable(true)]);
    let mut schema = m.schema.project(&kept).ctx("schema")?.merge(&new).ctx("schema")?;
    schema.try_set_field_id(Some(m.max_field_id())).ctx("schema")?;
    let field = schema.fields.pop().expect("the merged field comes last");
    schema.fields.insert(at, field);
    commit_op(store, t, &m, Operation::Project { schema, preserves_nullability: true }).await
}

#[derive(Clone, Debug)]
pub struct Carry {
    pub from: RowAddr,
    pub to: u32,
    pub column: String,
}
#[derive(Clone, Debug)]
pub struct Reinsert {
    pub table: TableId,
    pub delete: Vec<RowAddr>,
    pub rows: RecordBatch,
    pub carry: Vec<Carry>,
    pub ids: Range<u64>,
    pub index: Vec<String>,
}
pub async fn reinsert(store: &Store, catalog: &Catalog, e: Reinsert) -> Result<Vec<FileRef>> {
    let (t, delete) = (e.table, e.delete.clone());
    let written = reinsert_files(store, catalog, e).await?;
    let ch = Change { table: t, files: written.clone(), deletes: delete, job: None };
    commit(store, catalog, &[ch]).await?;
    Ok(written)
}
pub async fn reinsert_files(store: &Store, catalog: &Catalog, e: Reinsert) -> Result<Vec<FileRef>> {
    let (t, mut ids) = (e.table, e.ids.clone().map(FileId));
    let mut next = || ids.next().ok_or_else(|| Error::Invalid("re-insert: out of file ids".into()));
    let fragment = next()?;
    let (recipes, files) = match (e.carry.is_empty(), catalog.head(t).await?) {
        (false, Some(head)) => futures::try_join!(catalog.recipes(t), catalog.files(t, head))?,
        _ => Default::default(),
    };
    let mut cols: BTreeMap<&str, Vec<&Carry>> = BTreeMap::new();
    e.carry.iter().for_each(|c| cols.entry(&c.column).or_default().push(c));
    let mut reads = vec![];
    for (col, carry) in &cols {
        let rec = recipes.iter().find(|r| r.column_name == *col);
        let op = rec.ok_or_else(|| Error::Invalid(format!("no recipe for {col}")))?.op_key;
        let on =
            |f: &&File| f.column_name.as_deref() == Some(*col) && f.op_key == Some(op) && f.id != f.fragment;
        for f in files.iter().filter(on) {
            let offs: Vec<u32> =
                carry.iter().filter(|c| c.from.file() == f.fragment).map(|c| c.from.offset()).collect();
            if !offs.is_empty() {
                reads
                    .push(async move { Ok::<_, Error>((*col, cellrun_io::read_at(store, f, &offs).await?)) });
            }
        }
    }
    let read: Vec<(&str, CellRun)> = try_join_all(reads).await?;
    let mut gathered = vec![];
    for (col, mut carry) in cols {
        let runs: Vec<CellRun> = read.iter().filter(|r| r.0 == col).map(|r| r.1.clone()).collect();
        let op = runs.first().map(|r| r.op_key);
        carry.sort_by_key(|c| c.to);
        let pick = |c: &&Carry| Some((c.to, cellrun_io::cell(&runs, c.from, op?)?));
        let picked: Vec<_> = carry.iter().filter_map(pick).collect();
        if let (Some(op), false) = (op, picked.is_empty()) {
            gathered.push((next()?, cellrun_io::gather(fragment, col, op, &runs, &picked)?));
        }
    }
    let writes = gathered.iter().map(|(id, run)| cellrun_io::write(store, t, *id, run));
    let cells: Vec<CellRun> = gathered.iter().map(|g| g.1.clone()).collect();
    let (data, runs) = futures::try_join!(
        write_indexed(store, t, fragment, &e.rows, (&e.index, &cells)),
        try_join_all(writes)
    )?;
    Ok(std::iter::once(data).chain(runs).collect())
}

#[cfg(test)]
#[path = "tests/compact.rs"]
mod tests;
