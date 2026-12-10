//! Checked and shaped edit rows: keys, reserved names, `_pos`, row stamps, schema conformance.

use crate::blobs::{self, StreamPack};
use crate::catalog_put::{CatalogEdit, PROJECT};
pub(crate) use crate::chains::Pack;
use crate::literal::Frames;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use fg_deps_dylib::fg_deps::bytes::Bytes;
use fg_model::formats::blob_at;
use fg_model::ids::{FileId, Pos, TableId};
use fg_model::{Error, Result};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

struct Buf(fg_deps_dylib::fg_deps::arrow_buffer::Buffer);
impl AsRef<[u8]> for Buf {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

/// Receives chunked large-blob frames (`fg.blobs = chunk | last`) directly into a `StreamPack`.
#[derive(Default)]
pub(crate) struct StreamBlob(Option<(String, Option<StreamPack>)>);

impl StreamBlob {
    pub(crate) async fn push(&mut self, s: &crate::Shared, b: &RecordBatch) -> Result<bool> {
        let last = match b.schema().metadata().get(fg_model::rpc::BLOBS).map(String::as_str) {
            Some("chunk") => false,
            Some("last") => true,
            _ => return Ok(false),
        };
        let hashes = b.column_by_name("hash").and_then(|c| c.as_string_opt::<i32>());
        let bytes = b.column_by_name("bytes").and_then(|c| c.as_binary_opt::<i64>());
        let (Some(hashes), Some(bytes)) = (hashes, bytes) else {
            return Err(Error::Invalid("run blobs are rows of `hash` utf8 and `bytes` large_binary".into()));
        };
        if b.num_rows() != 1 || hashes.is_null(0) || bytes.is_null(0) {
            return Err(Error::Invalid("chunked blob frame needs one non-null row".into()));
        }
        let hash = hashes.value(0);
        if self.0.is_none() {
            let pack = if s.blob_at(hash).await?.is_some() {
                None
            } else {
                let id = FileId(s.blocks.files(1).await?.start);
                Some(StreamPack::new(&s.store, id, hash.to_owned())?)
            };
            self.0 = Some((hash.to_owned(), pack));
        }
        let (cur, pack) = self.0.as_mut().expect("active");
        if cur != hash {
            return Err(Error::Invalid(format!("interleaved blob chunk for {hash}")));
        }
        if let Some(pack) = pack {
            let (lo, hi) = (bytes.value_offsets()[0] as usize, bytes.value_offsets()[1] as usize);
            pack.push(Bytes::from_owner(Buf(bytes.values().clone())).slice(lo..hi)).await?;
        }
        if last && let Some((hash, Some(pack))) = self.0.take() {
            let (file, span) = pack.finish(&s.store).await?;
            crate::blocks::defer(s, vec![(PROJECT, CatalogEdit::Pack(pack_row(None, &file)))]).await?;
            s.remember_blob(&hash, blob_at(span));
        } else if last {
            self.0 = None;
        }
        Ok(true)
    }
}

/// A request's rows as they arrive, after storing the blobs of its `rpc::BLOBS` frames.
pub(crate) fn request_rows<'a>(s: &'a crate::Shared, frames: Frames<'a>) -> Frames<'a> {
    let next = move |(mut f, mut sb): (Frames<'a>, StreamBlob)| async move {
        while let Some(b) = f.try_next().await? {
            if sb.push(s, &b).await? {
                continue;
            }
            if b.schema().metadata().contains_key(fg_model::rpc::BLOBS) {
                s.put_blobs(&[b], false).await?;
                continue;
            }
            if b.num_columns() == 0 {
                return Ok(Some((b, (f, sb))));
            }
            b.column_by_name("id").map(|_| unreserved(&b)).transpose()?;
            return Ok(Some((s.located(b).await?, (f, sb))));
        }
        Ok(None)
    };
    Box::pin(futures::stream::try_unfold((frames, StreamBlob::default()), next))
}

/// An edit's rows, as one batch.
pub(crate) async fn edit_rows(s: &crate::Shared, batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    let frames = Box::pin(futures::stream::iter(batches.into_iter().map(Ok)));
    let rows: Vec<RecordBatch> = request_rows(s, frames).try_collect().await?;
    let first = rows.first().ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    Ok(concat_batches(&first.schema(), &rows)?)
}

/// `(hash, bytes)` blob rows of `rpc::BLOBS` batches, verified to hash to their name.
pub(crate) fn blob_rows(rows: &[RecordBatch]) -> Result<Vec<(&str, &[u8])>> {
    let mut out = vec![];
    for b in rows.iter().filter(|b| b.num_rows() > 0) {
        let hashes = b.column_by_name("hash").and_then(|c| c.as_string_opt::<i32>());
        let bytes = b.column_by_name("bytes").and_then(|c| c.as_binary_opt::<i64>());
        let (Some(hashes), Some(bytes)) = (hashes, bytes) else {
            return Err(Error::Invalid("run blobs are rows of `hash` utf8 and `bytes` large_binary".into()));
        };
        for (hash, data) in hashes.iter().zip(bytes.iter()).filter_map(|(h, d)| Some((h?, d?))) {
            if blobs::hash(data) != hash {
                return Err(Error::Invalid(format!("blob {hash} does not hash to its name")));
            }
            out.push((hash, data));
        }
    }
    Ok(out)
}

/// The `_id` values of `rows`, as text; empty for no rows.
pub(crate) fn ids(rows: &RecordBatch) -> Result<Vec<&str>> {
    if rows.num_rows() == 0 {
        return Ok(vec![]);
    }
    let col = rows.column_by_name("_id").ok_or_else(|| Error::Invalid("rows need an _id".into()))?;
    let col = col.as_string_opt::<i32>().ok_or_else(|| Error::Invalid("_id must be strings".into()))?;
    col.iter().map(|v| v.ok_or_else(|| Error::Invalid("_id is null".into()))).collect()
}

/// `rows` with `_id` (stringified `id`) first; rows carrying `_id` stay unchanged.
pub fn keyed(rows: &RecordBatch) -> Result<RecordBatch> {
    if rows.column_by_name("_id").is_some() || rows.num_rows() == 0 {
        return Ok(rows.clone());
    }
    let id = rows.column_by_name("id").ok_or_else(|| Error::Invalid("each row needs an id".into()))?;
    let text = cast(id, &DataType::Utf8).map_err(|e| Error::Invalid(format!("id: {e}")))?;
    let mut seen = HashMap::new();
    for (i, v) in text.as_string::<i32>().iter().enumerate() {
        let v = v.ok_or_else(|| Error::Invalid(format!("row {i} has a null id")))?;
        if let Some(j) = seen.insert(v, i) {
            return Err(Error::Invalid(format!("rows {j} and {i} have the same id {v:?}")));
        }
    }
    let mut fields = vec![Arc::new(Field::new("_id", DataType::Utf8, false))];
    fields.extend(rows.schema().fields().iter().cloned());
    let columns = [vec![text], rows.columns().to_vec()].concat();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

pub fn found(wanted: &[String], rows: &RecordBatch) -> Result<()> {
    let have: BTreeSet<&str> = ids(rows)?.into_iter().collect();
    match wanted.iter().find(|w| !have.contains(w.as_str())) {
        Some(id) => Err(Error::NotFound(format!("_id {id:?}"))),
        None => Ok(()),
    }
}

pub(crate) fn user(name: &str) -> bool {
    !name.starts_with('_')
}

pub(crate) fn unreserved(rows: &RecordBatch) -> Result<()> {
    match rows.schema().fields().iter().find(|f| !user(f.name())) {
        Some(f) => Err(Error::Invalid(format!("column {:?}: names starting with _ are reserved", f.name()))),
        None => Ok(()),
    }
}

/// `rows` in `schema`'s column order, null where lacking, new columns last.
pub(crate) fn conform(rows: RecordBatch, schema: Option<Schema>) -> Result<RecordBatch> {
    let Some(mut schema) = schema else { return Ok(rows) };
    let given = rows.schema();
    let added = given.fields().iter().filter(|f| schema.field_with_name(f.name()).is_err());
    let added: Vec<Field> = added.map(|f| f.as_ref().clone().with_nullable(true)).collect();
    schema = Schema::new([schema.fields().iter().map(|f| f.as_ref().clone()).collect(), added].concat());
    let col = |f: &Arc<Field>| match rows.column_by_name(f.name()) {
        Some(c) => Ok(c.clone()),
        None if f.is_nullable() => Ok(arrow_array::new_null_array(f.data_type(), rows.num_rows())),
        None => Err(Error::Invalid(format!("each row needs a value for column {:?}", f.name()))),
    };
    let columns = schema.fields().iter().map(col).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

pub(crate) fn same(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> bool {
    a.slice(i, 1).to_data() == b.slice(j, 1).to_data()
}

/// The one old row with values `new` names; unnamed columns keep theirs.
pub fn merge(old: &RecordBatch, new: &RecordBatch) -> Result<RecordBatch> {
    let schema = new.schema();
    let named: Vec<_> = schema.fields().iter().filter(|f| user(f.name())).collect();
    if named.is_empty() {
        return Err(Error::Invalid("an update needs a value".into()));
    }
    let mut columns = old.columns().to_vec();
    for f in named {
        let i = old
            .schema()
            .index_of(f.name())
            .map_err(|_| Error::Invalid(format!("no column {:?} to update", f.name())))?;
        columns[i] = new.column_by_name(f.name()).expect("named by its schema").clone();
    }
    Ok(RecordBatch::try_new(old.schema(), columns)?)
}

/// First row where literal `new` differs from stored `old` on `_id` and user columns; `None` if equal.
pub fn first_difference(old: &RecordBatch, new: &RecordBatch) -> Option<usize> {
    let names = |b: &RecordBatch| -> BTreeSet<String> {
        b.schema().fields().iter().map(|f| f.name().clone()).filter(|n| n == "_id" || user(n)).collect()
    };
    if names(old) != names(new) {
        return Some(0);
    }
    let cols: Vec<_> =
        names(new).iter().map(|n| (old.column_by_name(n).unwrap(), new.column_by_name(n).unwrap())).collect();
    let n = old.num_rows().min(new.num_rows());
    let diff = (0..n).find(|&i| cols.iter().any(|(a, b)| !same(a, i, b, i)));
    diff.or((old.num_rows() != new.num_rows()).then_some(n))
}

/// User columns of row `j` of `new` differing from row `i` of `old`, or missing from either.
pub fn changed(old: &RecordBatch, i: usize, new: &RecordBatch, j: usize) -> BTreeSet<String> {
    let (o, n) = (old.schema(), new.schema());
    let differ = |c: &&String| match (old.column_by_name(c), new.column_by_name(c)) {
        (Some(a), Some(b)) => !same(a, i, b, j),
        _ => true,
    };
    let names = o.fields().iter().chain(n.fields().iter()).map(|f| f.name()).filter(|c| user(c));
    names.filter(differ).cloned().collect()
}

/// Recipes whose cells a re-insert carries: those reading no changed or recomputing column.
pub fn carried<'a>(
    recipes: impl IntoIterator<Item = (&'a str, &'a [String])>,
    changed: &BTreeSet<String>,
) -> Vec<&'a str> {
    let (recipes, mut changed): (Vec<_>, BTreeSet<&str>) =
        (recipes.into_iter().collect(), changed.iter().map(String::as_str).collect());
    let reads = |args: &[String], ch: &BTreeSet<&str>| args.iter().any(|a| ch.contains(a.as_str()));
    while let Some(r) = recipes.iter().find(|(c, args)| !changed.contains(c) && reads(args, &changed)) {
        changed.insert(r.0);
    }
    recipes.into_iter().filter(|(_, args)| !reads(args, &changed)).map(|r| r.0).collect()
}

/// `rows` with `_pos = [block, from + i]` after `_id`, checking id uniqueness.
pub(crate) fn positioned(rows: &RecordBatch, block: i64, from: i64) -> Result<RecordBatch> {
    let ids = ids(rows)?;
    if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(Error::Invalid("rows repeat an _id".into()));
    }
    let pos: Vec<Pos> = (from..from + ids.len() as i64).map(|i| Pos(vec![block, i])).collect();
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos));
    let schema = rows.schema();
    let mut fields =
        vec![Field::new("_id", DataType::Utf8, false), Field::new("_pos", pos.data_type().clone(), false)];
    let empty = || arrow_array::new_empty_array(&DataType::Utf8);
    let mut columns = vec![rows.column_by_name("_id").cloned().unwrap_or_else(empty), pos];
    for (f, c) in schema.fields().iter().zip(rows.columns()).filter(|(f, _)| user(f.name())) {
        fields.push(f.as_ref().clone());
        columns.push(c.clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// `rows` with `__fg_h = row_stamp(block, from + i)` after `_pos`.
pub(crate) fn stamped(rows: RecordBatch, block: i64, from: i64) -> Result<RecordBatch> {
    if rows.column_by_name("_pos").is_none() {
        return Ok(rows);
    }
    let stamp = |i: usize| fg_logic::keys::row_stamp(block, (from + i as i64) as u64).0;
    let h = FixedSizeBinaryArray::try_from_iter((0..rows.num_rows()).map(stamp))?;
    let (schema, mut fields, mut columns) = (rows.schema(), vec![], vec![]);
    for (f, c) in schema.fields().iter().zip(rows.columns()).filter(|(f, _)| f.name() != "__fg_h") {
        fields.push(f.as_ref().clone());
        columns.push(c.clone());
        if f.name() == "_pos" {
            fields.push(Field::new("__fg_h", h.data_type().clone(), false));
            columns.push(Arc::new(h.clone()) as ArrayRef);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

pub(crate) fn positions(rows: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = rows.column_by_name("_pos").and_then(|p| p.as_list_opt::<i32>());
    Pos::from_arrow(pos.ok_or_else(|| Error::Corrupt("rows without _pos".into()))?)
}

pub(crate) fn pack_row(owner_ref: Option<String>, f: &fg_model::part::PackFile) -> fg_model::fleet::Pack {
    let (id, size, tail_start, tail_end) = (f.id, f.size, f.tail.start, f.tail.end);
    fg_model::fleet::Pack { id, owner_ref, size, tail_start, tail_end, version: 0 }
}

async fn put_rewritten(
    store: &fg_store::objstore::Store,
    catalog: &crate::catalog::Catalog,
    t: TableId,
    mut f: fg_model::record::File,
    next: &RecordBatch,
) -> Result<()> {
    let wf = crate::tables::write_indexed(store, t, f.id, next, &[]).await?;
    let gh = crate::tables::ref_group_key(t, &wf);
    f.value_type = serde_json::to_string(wf.schema.as_ref()).ok();
    f.extra = serde_json::to_string(&wf.extra).unwrap_or_default();
    (f.tail_start, f.tail_end, f.size) = (wf.tail.start, wf.tail.end, wf.size);
    let fid = f.id.0 as i64;
    catalog.put(&[f]).await?;
    sqlx::query("UPDATE sources SET group_hash = ?1 WHERE source_id = ?2 AND seq = ?3")
        .bind(gh.to_string())
        .bind(catalog.source_id(t))
        .bind(fid)
        .execute(catalog.ve().pool())
        .await
        .map_err(|e| Error::Failed(format!("update_source_hash: {e}")))?;
    crate::frag_cache::invalidate_frag_cache(store, t);
    Ok(())
}

pub(crate) async fn rename_field(
    store: &fg_store::objstore::Store,
    catalog: &crate::catalog::Catalog,
    t: TableId,
    lance: u64,
    from: &str,
    to: Option<&str>,
) -> Result<u64> {
    let Some(h) = catalog.head(t).await? else { return Ok(lance) };
    for f in catalog.files(t, h).await?.into_iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
        let b = crate::tables::read_fragment_file(store, &f).await?;
        if b.schema().index_of(from).is_err() {
            continue;
        }
        let (mut fields, mut cols) = (Vec::new(), Vec::new());
        for (i, field) in b.schema().fields().iter().enumerate() {
            if field.name() == from {
                if let Some(new_name) = to {
                    fields.push(Arc::new((**field).clone().with_name(new_name)));
                    cols.push(b.column(i).clone());
                }
            } else {
                fields.push(field.clone());
                cols.push(b.column(i).clone());
            }
        }
        put_rewritten(store, catalog, t, f, &RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
            .await?;
    }
    Ok(lance + 1)
}

pub(crate) async fn retype(
    store: &fg_store::objstore::Store,
    catalog: &crate::catalog::Catalog,
    t: TableId,
    lance: u64,
    col: &str,
    field: &Field,
) -> Result<u64> {
    let Some(h) = catalog.head(t).await? else { return Ok(lance) };
    for f in catalog.files(t, h).await?.into_iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
        let b = crate::tables::read_fragment_file(store, &f).await?;
        let Ok(idx) = b.schema().index_of(col) else { continue };
        let cast = fg_store::schema::cast(col, b.column(idx).as_ref(), field.data_type())?;
        let (mut fs, mut cs) =
            (b.schema().fields().iter().cloned().collect::<Vec<_>>(), b.columns().to_vec());
        (fs[idx], cs[idx]) = (Arc::new(field.clone()), cast);
        put_rewritten(store, catalog, t, f, &RecordBatch::try_new(Arc::new(Schema::new(fs)), cs)?).await?;
    }
    Ok(lance + 1)
}
