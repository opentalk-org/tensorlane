//! Pure Value-Edge table I/O for coordinator: `groups/<key>.lance`, `edges/<edge>/<group>.lance`,
//! FGLM L0 keymap tails, and system table helpers — matching `fg-node/src/storage.rs` byte-for-byte.

use crate::catalog::Catalog;
use arrow_array::{Array, ListArray, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_model::edge::{IndexValue, edge_path, group_path};
use fg_model::formats::{CellRun, Payload, Row};
use fg_model::ids::{Domain, FileId, JobId, Key, Pos, TableId};
use fg_model::part::MapKind;
use fg_model::record::{File, TableKind};
use fg_model::wire::TailRun;
use fg_model::{Error, Result};
use fg_store::index::{LsmRun, encode_lsm_run, probe_lsm_slice};
use fg_store::lance_write::{encode_lance, write_lance};
use fg_store::objstore::Store;
use fg_store::store;
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use object_store::path::Path;
use std::ops::Range;
use std::sync::Arc;

pub(crate) use crate::stage::{Base, Bases, Carry, Change, Reinsert, Reshape, Staged, stage};
#[cfg(test)]
pub(crate) use fg_store::objstore::OUTAGE;

pub(crate) const ERRORS: &str = "fg.errors";
pub(crate) const CALLS: &str = "fg.calls";
pub(crate) const LOGS: &str = "fg.logs";

tokio::task_local! {
    static DEFERRED: std::sync::Mutex<Vec<tokio::task::JoinHandle<Result<()>>>>;
}

pub(crate) async fn deferring<T>(f: impl std::future::Future<Output = T>) -> T {
    DEFERRED.scope(Default::default(), f).await
}

pub(crate) async fn landed() -> Result<()> {
    let tasks = DEFERRED.try_with(|m| std::mem::take(&mut *m.lock().unwrap())).unwrap_or_default();
    for r in futures::future::try_join_all(tasks).await.map_err(|e| Error::Failed(e.to_string()))? {
        r?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileKind {
    Fragment,
    Cells { fragment: FileId, column: String, op_key: Key, failed: u64, whole: bool, recipe: Option<Key> },
}

#[derive(Clone, Debug)]
pub struct FileRef {
    pub id: FileId,
    pub path: Path,
    pub kind: FileKind,
    pub schema: SchemaRef,
    pub rows: u64,
    pub size: u64,
    pub tail: Range<u64>,
    pub extra: Vec<TailRun>,
    pub span: Option<(Pos, Pos)>,
}

#[derive(Clone, Debug)]
pub(crate) struct Run {
    pub(crate) path: Path,
    pub(crate) tail: Range<u64>,
}

impl From<&FileRef> for Run {
    fn from(f: &FileRef) -> Self {
        Self { path: f.path.clone(), tail: f.tail.clone() }
    }
}

pub(crate) fn block_counter(t: TableId) -> String {
    format!("block:{}", t.0)
}

pub(crate) fn group_key(table: TableId, file: FileId) -> Key {
    Key::derive(Domain::Group, &[&table.0.to_le_bytes(), &file.0.to_le_bytes()])
}

pub(crate) fn group_obj_path(table: TableId, file: FileId) -> Path {
    Path::from(group_path(group_key(table, file)))
}

pub(crate) fn edge_key(table: TableId, file: FileId) -> Key {
    Key::derive(Domain::Cell, &[&table.0.to_le_bytes(), &file.0.to_le_bytes()])
}

pub(crate) fn edge_obj_path(table: TableId, file: FileId) -> Path {
    Path::from(edge_path(edge_key(table, file), group_key(table, file)))
}

/// Maps logical fragment/cell/pack names (`f<id>`, `c<id>`, `p<id>`) to deterministic Value-Edge paths.
pub(crate) fn file_path(_store: &Store, table: TableId, name: &str) -> Path {
    if let Some(id) = name.strip_prefix('f').and_then(|s| s.parse::<u64>().ok()) {
        return group_obj_path(table, FileId(id));
    }
    if let Some(id) = name.strip_prefix('c').and_then(|s| s.parse::<u64>().ok()) {
        return edge_obj_path(table, FileId(id));
    }
    if let Some(id) = name.strip_prefix('p').and_then(|s| s.parse::<u64>().ok()) {
        return Path::from(store::blob_pack_path(id));
    }
    Path::from(format!("groups/t{}_{name}.lance", table.0))
}

pub(crate) fn pos_key(pos: &Pos) -> String {
    let mut out = String::with_capacity(pos.0.len() * 17);
    for (i, &p) in pos.0.iter().enumerate() {
        if i > 0 {
            out.push('.');
        }
        let u = (p as u64) ^ (1u64 << 63);
        out.push_str(&format!("{u:016x}"));
    }
    out
}

pub(crate) fn id_keys(col: &dyn Array) -> Result<Vec<Key>> {
    let owned;
    let strs = match col.as_string_opt::<i32>() {
        Some(s) => s,
        None => {
            owned = cast(col, &DataType::Utf8)?;
            owned.as_string::<i32>()
        }
    };
    Ok((0..strs.len()).map(|i| fg_store::index::id_key(strs.value(i))).collect())
}

pub(crate) fn encode_tail<P: Payload>(entries: &[(Key, P)]) -> Result<Vec<u8>> {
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

pub(crate) async fn keymap_lookup<P: Payload>(
    store: &Store,
    runs: &[Run],
    keys: &[Key],
) -> Result<Vec<Option<P>>> {
    let mut out = vec![None; keys.len()];
    if keys.is_empty() || runs.is_empty() {
        return Ok(out);
    }
    let futs = runs
        .iter()
        .rev()
        .filter(|r| !r.tail.is_empty())
        .map(|run| async move { probe_lsm_slice(store, &run.path, run.tail.clone(), keys).await.ok() });
    for hits in futures::future::join_all(futs).await.into_iter().flatten() {
        for (i, k) in keys.iter().enumerate() {
            if out[i].is_none()
                && let Some(IndexValue::Inline(b)) = hits.get(k)
                && b.len() == P::WIDTH
            {
                out[i] = Some(P::get(b));
            }
        }
    }
    Ok(out)
}

pub(crate) fn one_batch(mut bs: Vec<RecordBatch>) -> Result<RecordBatch> {
    match bs.len() {
        0 => Err(Error::Corrupt("empty lance group".into())),
        1 => Ok(bs.pop().unwrap()),
        _ => Ok(concat_batches(&bs[0].schema(), &bs)?),
    }
}

fn pos_span(rows: &RecordBatch) -> Option<(Pos, Pos)> {
    let list = rows.column_by_name("_pos")?.as_any().downcast_ref::<ListArray>()?;
    let n = rows.num_rows();
    if n == 0 {
        return None;
    }
    let lo = Pos::from_arrow(&list.slice(0, 1)).ok()?.pop()?;
    let hi = Pos::from_arrow(&list.slice(n - 1, 1)).ok()?.pop()?;
    Some((lo, hi))
}

pub(crate) async fn write_fragment(s: &Store, t: TableId, id: FileId, rows: &RecordBatch) -> Result<FileRef> {
    write_indexed(s, t, id, rows, &[]).await
}

pub(crate) async fn write_indexed(
    store: &Store,
    table: TableId,
    id: FileId,
    rows: &RecordBatch,
    index: &[String],
) -> Result<FileRef> {
    let mut buf = match rows.column_by_name("_id") {
        Some(c) => {
            let es: Vec<_> = id_keys(c)?
                .into_iter()
                .enumerate()
                .map(|(r, k)| (k, Row { file: id, row: r as u32 }))
                .collect();
            encode_tail(&es)?
        }
        None => vec![],
    };
    let id_len = buf.len() as u64;
    let mut rel_extra = Vec::new();
    for col in index {
        let Some(arr) = rows.column_by_name(col) else { continue };
        let es: Vec<_> = id_keys(arr)?
            .into_iter()
            .enumerate()
            .map(|(r, k)| (k, Row { file: id, row: r as u32 }))
            .collect();
        let enc = encode_tail(&es)?;
        let off = buf.len() as u64;
        buf.extend_from_slice(&enc);
        rel_extra.push((col.clone(), off..buf.len() as u64));
    }
    let path = group_obj_path(table, id);
    let (tr, size) = if DEFERRED.try_with(|_| ()).is_ok() {
        let (bytes, tr, size) = encode_lance(rows, &buf).await?;
        let (s, p) = (store.clone(), path.clone());
        let h = tokio::spawn(async move { s.put(&p, bytes).await });
        let _ = DEFERRED.try_with(|m| m.lock().unwrap().push(h));
        (tr, size)
    } else {
        write_lance(store, path.clone(), rows, &buf).await?
    };
    let extra = rel_extra
        .into_iter()
        .map(|(column, r)| TailRun {
            map: MapKind::Index { table, column },
            range: tr.start + r.start..tr.start + r.end,
        })
        .collect();
    Ok(FileRef {
        id,
        path,
        kind: FileKind::Fragment,
        schema: rows.schema(),
        rows: rows.num_rows() as u64,
        size,
        tail: tr.start..tr.start + id_len,
        extra,
        span: pos_span(rows),
    })
}

pub(crate) async fn read_fragment(store: &Store, table: TableId, file: FileId) -> Result<RecordBatch> {
    one_batch(store::read_group(store, group_key(table, file)).await?)
}

pub(crate) async fn read_cell_run(store: &Store, f: &File) -> Result<CellRun> {
    let bs = store::read_edge(store, edge_key(f.table_id, f.id), group_key(f.table_id, f.id)).await?;
    CellRun::from_batch(&one_batch(bs)?)
}

pub(crate) async fn system_table(catalog: &Catalog, name: &str) -> Result<TableId> {
    catalog.table(name, TableKind::System).await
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

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(crate) struct LeaseSet {
    pub(crate) set: String,
    pub(crate) lo: u32,
    pub(crate) hi: u32,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(crate) struct NodeLease {
    pub(crate) node: String,
    pub(crate) org: String,
    pub(crate) project: String,
    pub(crate) job: JobId,
    pub(crate) generation: u64,
    pub(crate) sets: Vec<LeaseSet>,
}

#[async_trait::async_trait]
pub trait Fleet: Send + Sync {
    async fn update(&self, version: &str) -> Result<String>;
    async fn join(&self) -> Result<String>;
    async fn remove(&self, org: &str, name: &str) -> Result<()>;
    async fn forget(&self, cert: &str) -> Result<()>;
}

pub(crate) fn parse_schema(spec: &str) -> SchemaRef {
    let ts = DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into()));
    let fs: Vec<Field> = spec
        .split(',')
        .map(|c| {
            let (n, t) = c.trim().split_once(' ').expect("name type");
            let (t, nu) = t.strip_suffix('?').map_or((t, false), |t| (t, true));
            let dt = match t {
                "utf8" => DataType::Utf8,
                "i64" => DataType::Int64,
                "u32" => DataType::UInt32,
                "u64" => DataType::UInt64,
                "f64" => DataType::Float64,
                "bool" => DataType::Boolean,
                "ts" => ts.clone(),
                "pos" => fg_model::ids::pos_type(),
                _ => unreachable!("col type {t}"),
            };
            Field::new(n, dt, nu)
        })
        .collect();
    Arc::new(Schema::new(fs))
}

pub(crate) fn reg_versions(
    ctx: &lance::deps::datafusion::prelude::SessionContext,
    vs: &[fg_model::record::Version],
    names: &std::collections::HashMap<TableId, String>,
) -> Result<()> {
    use crate::sys_tbl::{arr, opt_str, reg, str_col, ts_col};
    reg(
        ctx,
        "versions",
        "table_name utf8, version i64, job utf8?, committed ts?, rows i64, kind utf8",
        vec![
            str_col(vs.iter().map(|v| names.get(&v.table_id).map_or("", String::as_str))),
            arr::<arrow_array::Int64Array, _>(vs.iter().map(|v| Some(v.version as i64))),
            opt_str(vs.iter().map(|v| v.job.map(|j| j.to_string()))),
            ts_col(vs.iter().map(|v| Some(v.committed.0))),
            arr::<arrow_array::Int64Array, _>(vs.iter().map(|v| Some(v.rows as i64))),
            str_col(vs.iter().map(|v| format!("{:?}", v.kind).to_lowercase())),
        ],
    )
}
