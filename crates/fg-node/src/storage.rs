//! Pure Value-Edge storage I/O primitives for `fg-node` distributed drivers:
//! Group Lance (`groups/<key>.lance`), Edge Lance (`edges/<edge>/<group>.lance`),
//! embedded L0 `FGLM` tails (`index`), 3-tier Blobs (re-exported from `publish::blobs`),
//! and Arrow schema/record helpers (`id_keys`, `keep_reads`, `dataset_rows`).

use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::edge::{IndexValue, edge_path, group_path};
use fg_model::formats::{CellRun, Payload};
use fg_model::ids::{Domain, FileId, JobId, Key, Pos, TableId};
use fg_model::part::MapKind;
use fg_model::record::{File, Recipe};
use fg_model::wire::TailRun;
use fg_model::{Error, Result};
use fg_store::index::{LsmRun, encode_lsm_run};
use fg_store::objstore::Store;
use fg_store::{lance_write::encode_lance, store};
use lance::deps::datafusion::arrow::compute::{cast, concat, concat_batches};
use object_store::path::Path;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

pub(crate) use crate::publish::blobs::{
    PackWriter, StreamPack, blob_key, locate_blob, prefetch_blobs, read_blob,
};
pub(crate) use crate::scan::*;

pub(crate) const ERRORS: &str = "fg.errors";
pub(crate) const CALLS: &str = "fg.calls";
pub(crate) const LOGS: &str = "fg.logs";
pub(crate) const BLOB_PACK_TARGET: usize = 64 << 20;

#[derive(Clone, Debug)]
pub enum FileKind {
    Fragment,
    Cells { fragment: FileId, column: String, op_key: Key, failed: u64 },
}

#[derive(Clone, Debug)]
pub struct FileRef {
    pub id: FileId,
    pub kind: FileKind,
    pub schema: SchemaRef,
    pub rows: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub extra: Vec<TailRun>,
    pub span: Option<(Pos, Pos)>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ref {
    pub table: TableId,
    pub file: FileId,
    pub row: u32,
}

#[derive(Clone, Debug)]
pub(crate) struct Run {
    pub(crate) file: FileId,
    pub(crate) path: Path,
    pub(crate) tail: Range<u64>,
}

pub(crate) fn group_key(table: TableId, file: FileId) -> Key {
    Key::derive(Domain::Group, &[&table.0.to_le_bytes(), &file.0.to_le_bytes()])
}
pub(crate) fn file_group_key(f: &File) -> Key {
    f.group_hash().unwrap_or_else(|| group_key(f.table_id, f.id))
}
#[cfg(test)]
pub(crate) fn ref_group_key(table: TableId, f: &FileRef) -> Key {
    f.extra
        .iter()
        .find_map(|e| match e.map {
            MapKind::Group(k) => Some(k),
            _ => None,
        })
        .unwrap_or_else(|| group_key(table, f.id))
}
pub(crate) fn edge_key(table: TableId, file: FileId) -> Key {
    Key::derive(Domain::Cell, &[&table.0.to_le_bytes(), &file.0.to_le_bytes()])
}
pub(crate) fn edge_obj_path(table: TableId, file: FileId) -> Path {
    Path::from(edge_path(edge_key(table, file), group_key(table, file)))
}

pub(crate) fn id_keys(col: &dyn Array) -> Result<Vec<Key>> {
    use rayon::prelude::*;
    let owned;
    let s = match col.as_string_opt::<i32>() {
        Some(s) => s,
        None => (owned = cast(col, &DataType::Utf8)?, owned.as_string::<i32>()).1,
    };
    let f = |i| fg_store::index::id_key(s.value(i));
    Ok(if s.len() >= 4096 {
        (0..s.len()).into_par_iter().map(f).collect()
    } else {
        (0..s.len()).map(f).collect()
    })
}
pub(crate) fn keep_reads(col: &str, fragment: FileId, recipes: &[Recipe], files: &[File]) -> String {
    let args = recipes.iter().find(|r| r.column_name == col).map(|r| &r.args.0[..]).unwrap_or(&[]);
    let ok = |f: &&File| {
        f.fragment == fragment
            && f.id != f.fragment
            && f.retired.is_none()
            && f.column_name.as_deref().is_some_and(|c| {
                args.iter().any(|a| a == c)
                    && recipes.iter().find(|r| r.column_name == c).is_none_or(|r| Some(r.op_key) == f.op_key)
            })
    };
    let mut cells: Vec<u64> = files.iter().filter(ok).map(|f| f.id.0).collect();
    cells.sort_unstable();
    cells.dedup();
    std::iter::once(format!("f{}", fragment.0))
        .chain(cells.into_iter().map(|id| format!("c{id}")))
        .collect::<Vec<_>>()
        .join(",")
}

pub(crate) fn dataset_rows(
    _name: &str,
    batch: &RecordBatch,
    job: JobId,
    at: (i64, i64),
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
    let mut cols = batch.columns().to_vec();
    if batch.column_by_name("_pos").is_none() {
        let pos: Vec<Pos> = (0..n).map(|i| Pos(vec![at.0, at.1 + i as i64])).collect();
        fields.push(Arc::new(Field::new("_pos", fg_model::ids::pos_type(), false)));
        cols.push(Arc::new(Pos::to_arrow(&pos)));
    }
    if batch.column_by_name("job").is_none() {
        fields.push(Arc::new(Field::new("job", DataType::Utf8, false)));
        cols.push(Arc::new(StringArray::from(vec![job.to_string(); n])));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn encode_tail<P: Payload>(entries: &[(Key, P)]) -> Result<Vec<u8>> {
    if entries.is_empty() {
        return Ok(vec![]);
    }
    let es = entries
        .iter()
        .map(|(k, p)| {
            let mut b = Vec::with_capacity(P::WIDTH);
            p.put(&mut b);
            (*k, IndexValue::Inline(b))
        })
        .collect();
    encode_lsm_run(&LsmRun::build(0, es))
}

pub(crate) use crate::publish::packs::{keymap_lookup, keymap_lookup_rows};

type CellBuf = (Vec<u32>, Vec<Key>, Vec<u32>, Vec<ArrayRef>);

pub(crate) struct CellWriter {
    column: String,
    op_key: Key,
    pub(crate) value_meta: std::collections::HashMap<String, String>,
    buf: BTreeMap<FileId, CellBuf>,
}

impl CellWriter {
    pub(crate) fn new(column: &str, op_key: Key) -> Self {
        Self { column: column.into(), op_key, value_meta: Default::default(), buf: BTreeMap::new() }
    }
    pub(crate) fn push(
        &mut self,
        fragment: FileId,
        offsets: &[u32],
        keys: &[Key],
        failed: &[u32],
        values: ArrayRef,
    ) -> Result<Option<CellRun>> {
        let e = self.buf.entry(fragment).or_default();
        e.0.extend_from_slice(offsets);
        e.1.extend_from_slice(keys);
        e.2.extend_from_slice(failed);
        e.3.push(values);
        Ok(None)
    }
    pub(crate) fn round(&mut self) -> Result<Vec<CellRun>> {
        std::mem::take(&mut self.buf)
            .into_iter()
            .map(|(fragment, (offsets, keys, failed, vals))| {
                Ok(CellRun {
                    fragment,
                    column: self.column.clone(),
                    op_key: self.op_key,
                    recipe: Key::default(),
                    offsets,
                    keys,
                    failed,
                    values: concat_widened(&vals)?,
                    value_meta: self.value_meta.clone(),
                })
            })
            .collect()
    }
}

fn widen_type(a: DataType, b: DataType) -> DataType {
    match (a, b) {
        (DataType::Null, x) | (x, DataType::Null) => x,
        (DataType::List(fa), DataType::List(fb)) => DataType::List(Arc::new(Field::new(
            fa.name(),
            widen_type(fa.data_type().clone(), fb.data_type().clone()),
            true,
        ))),
        (DataType::LargeList(fa), DataType::LargeList(fb)) => DataType::LargeList(Arc::new(Field::new(
            fa.name(),
            widen_type(fa.data_type().clone(), fb.data_type().clone()),
            true,
        ))),
        (DataType::Struct(fa), DataType::Struct(fb)) if fa.len() == fb.len() => DataType::Struct(
            fa.iter()
                .zip(fb.iter())
                .map(|(x, y)| {
                    Arc::new(Field::new(
                        x.name(),
                        widen_type(x.data_type().clone(), y.data_type().clone()),
                        x.is_nullable() || y.is_nullable(),
                    ))
                })
                .collect(),
        ),
        (x, _) => x,
    }
}

pub(crate) fn concat_widened(vals: &[ArrayRef]) -> Result<ArrayRef> {
    if vals.len() == 1 {
        return Ok(vals[0].clone());
    }
    let dt = vals.iter().map(|a| a.data_type().clone()).reduce(widen_type).unwrap();
    let norm: Vec<ArrayRef> = vals
        .iter()
        .map(|a| match a.data_type() {
            t if *t == dt => Ok(a.clone()),
            DataType::Null => Ok(arrow_array::new_null_array(&dt, a.len())),
            _ => Ok(cast(a.as_ref(), &dt)?),
        })
        .collect::<Result<_>>()?;
    let refs: Vec<&dyn Array> = norm.iter().map(ArrayRef::as_ref).collect();
    Ok(concat(&refs)?)
}

async fn resolve_refs(store: &Store, run: &CellRun, refs: &[(usize, Ref)]) -> Result<CellRun> {
    if refs.is_empty() {
        return Ok(run.clone());
    }
    let mut loaded: BTreeMap<(TableId, FileId), ArrayRef> = BTreeMap::new();
    for (_, r) in refs {
        if let std::collections::btree_map::Entry::Vacant(e) = loaded.entry((r.table, r.file)) {
            match store::read_edge(store, edge_key(r.table, r.file), group_key(r.table, r.file)).await {
                Ok(bs) => _ = e.insert(CellRun::from_batch(&one_batch(bs)?)?.values),
                Err(Error::NotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
    }
    let ref_map: BTreeMap<usize, &Ref> = refs.iter().map(|(i, r)| (*i, r)).collect();
    let slices: Vec<ArrayRef> = (0..run.values.len())
        .map(|i| match ref_map.get(&i).and_then(|r| loaded.get(&(r.table, r.file)).map(|v| (v, r.row))) {
            Some((v, row)) => v.slice(row as usize, 1),
            None => run.values.slice(i, 1),
        })
        .collect();
    let mut resolved = run.clone();
    resolved.values = concat_widened(&slices)?;
    Ok(resolved)
}

pub(crate) async fn write_cell_run(
    store: &Store,
    table: TableId,
    id: FileId,
    run: &CellRun,
    refs: &[(usize, Ref)],
) -> Result<FileRef> {
    let run = resolve_refs(store, run, refs).await?;
    let batch = run.to_batch()?;
    let tail = encode_tail(&fg_logic::commit::entries(&run, id)?)?;
    let (_, size, tr) =
        store::write_edge_with_tail(store, edge_key(table, id), group_key(table, id), &batch, &tail).await?;
    let kind = FileKind::Cells {
        fragment: run.fragment,
        column: run.column.clone(),
        op_key: run.op_key,
        failed: run.failed.len() as u64,
    };
    let (schema, rows, size) = (batch.schema(), batch.num_rows() as u64, size as u64);
    Ok(FileRef { id, kind, schema, rows, size, tail: tr, extra: vec![], span: None })
}

pub(crate) async fn read_cell_run(store: &Store, f: &File) -> Result<CellRun> {
    let bs = store::read_edge(store, edge_key(f.table_id, f.id), group_key(f.table_id, f.id)).await?;
    CellRun::from_batch(&one_batch(bs)?)
}

pub(crate) fn one_batch(mut bs: Vec<RecordBatch>) -> Result<RecordBatch> {
    match bs.len() {
        0 => Err(Error::Corrupt("empty lance group".into())),
        1 => Ok(bs.pop().unwrap()),
        _ => Ok(concat_batches(&bs[0].schema(), &bs)?),
    }
}

fn pos_span(rows: &RecordBatch) -> Option<(Pos, Pos)> {
    let (l, n) = (rows.column_by_name("_pos")?.as_any().downcast_ref::<ListArray>()?, rows.num_rows());
    let at = |i| Pos::from_arrow(&l.slice(i, 1)).ok()?.pop();
    (n > 0).then(|| Some((at(0)?, at(n - 1)?)))?
}
pub(crate) async fn write_fragment(s: &Store, t: TableId, id: FileId, rows: &RecordBatch) -> Result<FileRef> {
    write_indexed_keys(s, t, id, rows, &[], None).await
}
pub(crate) async fn write_indexed(
    s: &Store,
    t: TableId,
    id: FileId,
    r: &RecordBatch,
    ix: &[String],
) -> Result<FileRef> {
    write_indexed_keys(s, t, id, r, ix, None).await
}
pub(crate) async fn write_indexed_keys(
    store: &Store,
    table: TableId,
    id: FileId,
    rows: &RecordBatch,
    index: &[String],
    pre_ids: Option<&[Key]>,
) -> Result<FileRef> {
    let id_col = pre_ids.is_none().then(|| rows.column_by_name("_id").cloned()).flatten();
    let (pre, ix) = (
        pre_ids.map(<[Key]>::to_vec),
        index
            .iter()
            .filter_map(|c| rows.column_by_name(c).map(|a| (c.clone(), a.clone())))
            .collect::<Vec<_>>(),
    );
    type TailOut = (Vec<u8>, u64, Vec<(String, Range<u64>)>);
    let task = tokio::task::spawn_blocking(move || -> Result<TailOut> {
        let enc = |ks: &[Key]| fg_store::lance_write::encode_row_lsm_run(0, ks);
        let mut buf = match pre {
            Some(ks) => enc(&ks)?,
            None => id_col.map(|c| enc(&id_keys(c.as_ref())?)).transpose()?.unwrap_or_default(),
        };
        let (id_len, mut rel) = (buf.len() as u64, Vec::with_capacity(ix.len()));
        for (col, arr) in ix {
            let (e, off) = (enc(&id_keys(arr.as_ref())?)?, buf.len() as u64);
            buf.extend_from_slice(&e);
            rel.push((col, off..buf.len() as u64));
        }
        Ok((buf, id_len, rel))
    });
    let (buf, id_len, rel) = task.await.map_err(|e| Error::Failed(format!("tail task: {e}")))??;
    let (bytes, tr, size) = encode_lance(rows, &buf).await?;
    let gh = Key::derive(Domain::Group, &[&bytes]);
    store.put(&Path::from(group_path(gh)), bytes).await?;
    let mut extra: Vec<TailRun> = rel
        .into_iter()
        .map(|(column, r)| TailRun {
            map: MapKind::Index { table, column },
            range: tr.start + r.start..tr.start + r.end,
        })
        .collect();
    extra.push(TailRun { map: MapKind::Group(gh), range: 0..0 });
    Ok(FileRef {
        id,
        kind: FileKind::Fragment,
        schema: rows.schema(),
        rows: rows.num_rows() as u64,
        size,
        tail: tr.start..tr.start + id_len,
        extra,
        span: pos_span(rows),
    })
}

pub(crate) fn addressed((file, first): (FileId, u32), rows: &RecordBatch) -> Result<RecordBatch> {
    let n = first + rows.num_rows() as u32;
    let addr = arrow_array::UInt64Array::from_iter_values(
        (first..n).map(|o| u64::from(fg_model::ids::RowAddr::new(file, o))),
    );
    let (schema, at) = (rows.schema(), crate::cell::ADDR);
    let kept = schema.fields().iter().cloned().zip(rows.columns().to_vec()).filter(|c| c.0.name() != at);
    let addr = (Arc::new(arrow_schema::Field::new(at, DataType::UInt64, true)), Arc::new(addr) as ArrayRef);
    let (fields, columns): (Vec<_>, Vec<_>) = std::iter::once(addr).chain(kept).unzip();
    let schema = arrow_schema::Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}
