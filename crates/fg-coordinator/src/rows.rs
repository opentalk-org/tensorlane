//! The rows of edits, checked and shaped before anything is written: a request's rows, keys
//! (`_id` from `id`), reserved names, positions (`_pos`) and row stamps, the stored schema's
//! column order, and the comparisons literal sync and re-inserts make.

use crate::literal::Frames;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use fg_deps_dylib::fg_deps::bytes::Bytes;
use fg_model::formats::{Span, blob_at};
use fg_model::ids::{FileId, GenId, Pos, TableId};
use fg_model::lease::Base64;
use fg_model::wire;
use fg_model::{Error, Result};
use fg_store::blobs::PackWriter;
use fg_store::reconcile::{CatalogEdit, PROJECT};
use futures::TryStreamExt;
use lance::deps::datafusion::arrow::compute::{cast, concat_batches};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

/// A request's rows as they arrive, after storing the blobs its `Path` values name (the
/// `rpc::BLOBS` frames, sent first).
pub(crate) fn request_rows<'a>(s: &'a crate::Shared, frames: Frames<'a>) -> Frames<'a> {
    Box::pin(frames.try_filter_map(move |b| async move {
        if b.schema().metadata().contains_key(fg_model::rpc::BLOBS) {
            return s.put_blobs(&[b]).await.map(|()| None);
        }
        if b.num_columns() == 0 {
            return Ok(Some(b)); // an empty literal: no columns, no rows
        }
        unreserved_records(&b)?;
        s.located(b).await.map(Some)
    }))
}

/// An edit's rows, as one batch.
pub(crate) async fn edit_rows(s: &crate::Shared, batches: Vec<RecordBatch>) -> Result<RecordBatch> {
    let frames = Box::pin(futures::stream::iter(batches.into_iter().map(Ok)));
    let rows: Vec<RecordBatch> = request_rows(s, frames).try_collect().await?;
    let first = rows.first().ok_or_else(|| Error::Invalid("the request has no rows".into()))?;
    Ok(concat_batches(&first.schema(), &rows)?)
}

/// How many blobs `Shared::carry` keeps.
const CARRIED: usize = 8;

/// The `(hash, bytes)` blob rows of a request's `rpc::BLOBS` batches, each checked to hash to its name.
pub(crate) fn blob_rows(rows: &[RecordBatch]) -> Result<Vec<(&str, &[u8])>> {
    let mut out = vec![];
    for b in rows.iter().filter(|b| b.num_rows() > 0) {
        let hashes = b.column_by_name("hash").and_then(|c| c.as_string_opt::<i32>());
        let bytes = b.column_by_name("bytes").and_then(|c| c.as_binary_opt::<i64>());
        let (Some(hashes), Some(bytes)) = (hashes, bytes) else {
            return Err(Error::Invalid("run blobs are rows of `hash` utf8 and `bytes` large_binary".into()));
        };
        for (hash, data) in hashes.iter().zip(bytes.iter()).filter_map(|(h, d)| Some((h?, d?))) {
            if fg_store::blobs::hash(data) != hash {
                return Err(Error::Invalid(format!("blob {hash} does not hash to its name")));
            }
            out.push((hash, data));
        }
    }
    Ok(out)
}

impl crate::Shared {
    /// Stores the blobs of a request's rows that no pack holds.
    pub(crate) async fn put_blobs(&self, rows: &[RecordBatch]) -> Result<()> {
        for (hash, data) in blob_rows(rows)? {
            if self.blob_at(hash).await?.is_none() {
                let (id, data) = (FileId(self.blocks.files(1).await?.start), Bytes::copy_from_slice(data));
                self.upload(id, hash.to_owned(), data).await.map_err(Error::Failed)?;
            }
        }
        Ok(())
    }

    /// `put_blobs` for a run's bundle: one the leases carry (`carry`) and no pack holds is put by
    /// the lease that writes the run's first files (`Carried::Put`), beside them: no round trip.
    pub(crate) async fn put_bundle(&self, rows: &[RecordBatch]) -> Result<()> {
        for (hash, data) in blob_rows(rows)? {
            let stored = self.blob_at(hash).await?.is_some();
            if !self.carry(hash, data, stored) && !stored {
                let (id, data) = (FileId(self.blocks.files(1).await?.start), Bytes::copy_from_slice(data));
                self.upload(id, hash.to_owned(), data).await.map_err(Error::Failed)?;
            }
        }
        Ok(())
    }

    /// PUTs a pack of blob `hash` at `id`, then records it; a failed one is forgotten.
    async fn upload(&self, id: FileId, hash: String, data: Bytes) -> std::result::Result<(), String> {
        let len = data.len() as u64;
        let put = async {
            let mut pack = PackWriter::new(id);
            pack.push(fg_store::blobs::key(&hash)?, data);
            let row = pack_row(None, &pack.finish(&self.store).await?);
            crate::blocks::defer(self, vec![(PROJECT, CatalogEdit::Pack(row))]).await
        };
        if let Err(e) = put.await {
            self.blobs.lock().unwrap().remove(&hash);
            return Err(format!("blob {hash}: {e}"));
        }
        self.remember_blob(&hash, blob_at(Span { pack: id, off: 0, len }));
        Ok(())
    }

    /// Keeps blob `hash` for the leases that run it, the last `CARRIED` of at most 1 MiB, owed
    /// unless `stored`; whether it does.
    fn carry(&self, hash: &str, data: &[u8], stored: bool) -> bool {
        let mut carried = self.carried.lock().unwrap();
        if data.len() <= 1 << 20 && !carried.iter().any(|(h, ..)| h == hash) {
            while carried.len() >= CARRIED
                && let Some(i) = carried.iter().rposition(|c| c.3 == Pack::Stored)
            {
                carried.remove(i); // an owed one stays: no pack holds it yet
            }
            carried.push_front((hash.to_owned(), data.to_vec(), Default::default(), Pack::Owed(None)));
        }
        for (.., pack) in carried.iter_mut().filter(|(h, ..)| h == hash) {
            *pack = match (stored, *pack) {
                (true, _) => Pack::Stored,
                (false, Pack::Stored) => Pack::Owed(None),
                (false, owed) => owed,
            };
        }
        data.len() <= 1 << 20
    }

    /// The bytes of blob `hash` for lease `g` on node `to`: to put as its pack when it is owed and
    /// no other live lease owes it, else for every lease until the lease names where it is
    /// (`located`), then once per node.
    pub(crate) fn carried(&self, hash: &str, to: u64, g: GenId, located: bool) -> Option<wire::Carried> {
        let mut carried = self.carried.lock().unwrap();
        let (_, bytes, sent, pack) = carried.iter_mut().find(|(h, ..)| h == hash)?;
        let live = |o: GenId| o != g && self.fleet.lock().unwrap().leases.contains_key(&o);
        if let Pack::Owed(owner) = pack
            && !owner.is_some_and(live)
        {
            (*owner, _) = (Some(g), sent.insert(to));
            return Some(wire::Carried::Put(Base64(bytes.clone())));
        }
        (sent.insert(to) || !located).then(|| wire::Carried::Read(Base64(bytes.clone())))
    }

    /// Stores bundle `hash` if still owed (its job ends with no lease that put it): run history
    /// always holds a job's code.
    pub(crate) async fn store_owed(&self, hash: Option<&str>) -> Result<()> {
        let owed = |c: &&crate::Carried| Some(c.0.as_str()) == hash && matches!(c.3, Pack::Owed(_));
        let Some((hash, data)) =
            self.carried.lock().unwrap().iter().find(owed).map(|c| (c.0.clone(), c.1.clone()))
        else {
            return Ok(());
        };
        let id = FileId(self.blocks.files(1).await?.start);
        self.upload(id, hash.clone(), data.into()).await.map_err(Error::Failed)?;
        self.carried.lock().unwrap().iter_mut().filter(|c| c.0 == hash).for_each(|c| c.3 = Pack::Stored);
        Ok(())
    }

    /// Lease `g` committed the bundle pack it owed.
    pub(crate) fn bundle_stored(&self, g: GenId) {
        let mut carried = self.carried.lock().unwrap();
        carried.iter_mut().filter(|c| c.3 == Pack::Owed(Some(g))).for_each(|c| c.3 = Pack::Stored);
    }
}

/// Whether a carried bundle's pack is stored, or owed by a lease (`Carried::Put`) once one is sent.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Pack {
    Stored,
    Owed(Option<GenId>),
}

/// The `_id` values of `rows`, as text; none for no rows (a scan that matched nothing).
pub(crate) fn ids(rows: &RecordBatch) -> Result<Vec<&str>> {
    if rows.num_rows() == 0 {
        return Ok(vec![]);
    }
    let col = rows.column_by_name("_id").ok_or_else(|| Error::Invalid("rows need an _id".into()))?;
    let col = col.as_string_opt::<i32>().ok_or_else(|| Error::Invalid("_id must be strings".into()))?;
    col.iter().map(|v| v.ok_or_else(|| Error::Invalid("_id is null".into()))).collect()
}

/// `rows` with `_id`, the string form of each row's `id`, first; rows that carry `_id` stay.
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
    let columns = [vec![text.clone()], rows.columns().to_vec()].concat();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// Fails naming the first of `wanted` that `rows` lacks.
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

/// `unreserved` on a client's records (they carry `id`; `_id` comes from it).
pub(crate) fn unreserved_records(rows: &RecordBatch) -> Result<()> {
    if rows.column_by_name("id").is_some() { unreserved(rows) } else { Ok(()) }
}

/// Fails naming the first column of `rows` whose name the system reserves (`_…`).
pub(crate) fn unreserved(rows: &RecordBatch) -> Result<()> {
    match rows.schema().fields().iter().find(|f| !user(f.name())) {
        Some(f) => Err(Error::Invalid(format!("column {:?}: names starting with _ are reserved", f.name()))),
        None => Ok(()),
    }
}

/// `rows` in the column order of the table's fragments (`schema`), null where they lack a column;
/// columns the table lacks come last (a redefinition or append may add one).
pub(crate) fn conform(rows: RecordBatch, schema: Option<Schema>) -> Result<RecordBatch> {
    let Some(mut schema) = schema else { return Ok(rows) };
    let given = rows.schema();
    let added = given.fields().iter().filter(|f| schema.field_with_name(f.name()).is_err()).cloned();
    let added: Vec<Field> = added.map(|f| f.as_ref().clone().with_nullable(true)).collect();
    schema = Schema::new([schema.fields().iter().map(|f| f.as_ref().clone()).collect(), added].concat());
    let column = |f: &Arc<Field>| match rows.column_by_name(f.name()) {
        Some(c) => Ok(c.clone()),
        None if f.is_nullable() => Ok(arrow_array::new_null_array(f.data_type(), rows.num_rows())),
        None => Err(Error::Invalid(format!("each row needs a value for column {:?}", f.name()))),
    };
    let columns = schema.fields().iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

pub(crate) fn same(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> bool {
    a.slice(i, 1).to_data() == b.slice(j, 1).to_data()
}

/// The one old row with the values `new` names; the columns it does not name keep theirs.
pub fn merge(old: &RecordBatch, new: &RecordBatch) -> Result<RecordBatch> {
    let schema = new.schema();
    let named: Vec<&Arc<Field>> = schema.fields().iter().filter(|f| user(f.name())).collect();
    if named.is_empty() {
        return Err(Error::Invalid("an update needs a value".into()));
    }
    let mut columns = old.columns().to_vec();
    for f in named {
        let i = old.schema().index_of(f.name());
        let i = i.map_err(|_| Error::Invalid(format!("no column {:?} to update", f.name())))?;
        columns[i] = new.column_by_name(f.name()).expect("named by its schema").clone();
    }
    Ok(RecordBatch::try_new(old.schema(), columns)?)
}

/// The first row at which literal `new` differs from the stored `old` (in `_pos` order), on `_id`
/// and the literal's columns; `None` when they are equal.
pub fn first_difference(old: &RecordBatch, new: &RecordBatch) -> Option<usize> {
    let names = |b: &RecordBatch| -> BTreeSet<String> {
        let fields = b.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        fields.into_iter().filter(|n| n == "_id" || user(n)).collect()
    };
    if names(old) != names(new) {
        return Some(0);
    }
    let columns: Vec<(&ArrayRef, &ArrayRef)> =
        names(new).iter().map(|n| (old.column_by_name(n).unwrap(), new.column_by_name(n).unwrap())).collect();
    let n = old.num_rows().min(new.num_rows());
    let differs = (0..n).find(|&i| columns.iter().any(|(a, b)| !same(a, i, b, i)));
    differs.or((old.num_rows() != new.num_rows()).then_some(n))
}

/// The user columns of row `j` of `new` whose values differ from row `i` of `old`, or that only
/// one of them has.
pub fn changed(old: &RecordBatch, i: usize, new: &RecordBatch, j: usize) -> BTreeSet<String> {
    let (o, n) = (old.schema(), new.schema());
    let names = o.fields().iter().chain(n.fields().iter()).map(|f| f.name()).filter(|c| user(c));
    let differ = |c: &&String| match (old.column_by_name(c), new.column_by_name(c)) {
        (Some(a), Some(b)) => !same(a, i, b, j),
        _ => true,
    };
    names.filter(differ).cloned().collect()
}

/// The recipes (column, argument columns) whose cells a re-insert carries: those reading no
/// changed column, nor a column that recomputes (results depend only on what was read).
pub fn carried<'a>(
    recipes: impl IntoIterator<Item = (&'a str, &'a [String])>,
    changed: &BTreeSet<String>,
) -> Vec<&'a str> {
    let (recipes, mut changed): (Vec<_>, BTreeSet<&str>) =
        (recipes.into_iter().collect(), changed.iter().map(String::as_str).collect());
    let reads = |args: &[String], changed: &BTreeSet<&str>| args.iter().any(|a| changed.contains(a.as_str()));
    while let Some(r) = recipes.iter().find(|(c, args)| !changed.contains(c) && reads(args, &changed)) {
        changed.insert(r.0);
    }
    recipes.into_iter().filter(|(_, args)| !reads(args, &changed)).map(|r| r.0).collect()
}

/// `rows` (`_id` and user columns) with `_pos = [block, from + i]` after `_id`, checking their ids.
pub(crate) fn positioned(rows: &RecordBatch, block: i64, from: i64) -> Result<RecordBatch> {
    let ids = ids(rows)?;
    if ids.iter().collect::<BTreeSet<_>>().len() != ids.len() {
        return Err(Error::Invalid("rows repeat an _id".into()));
    }
    let pos: Vec<Pos> = (from..from + ids.len() as i64).map(|i| Pos(vec![block, i])).collect();
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos));
    let schema = rows.schema();
    let rest = schema.fields().iter().zip(rows.columns()).filter(|(f, _)| user(f.name()));
    let (mut fields, mut columns) = (vec![Field::new("_id", DataType::Utf8, false)], vec![]);
    let empty = || arrow_array::new_empty_array(&DataType::Utf8);
    columns.push(rows.column_by_name("_id").cloned().unwrap_or_else(empty)); // none on an empty literal
    fields.push(Field::new("_pos", pos.data_type().clone(), false));
    columns.push(pos);
    for (f, c) in rest {
        fields.push(f.as_ref().clone());
        columns.push(c.clone());
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

/// `rows` with `__fg_h = row_stamp(block, from + i)` of row `i` of write block `block`, right after
/// `_pos`: an update keeps its row's position but gets a new block, so its stamp changes.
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

/// The `_pos` of each of `rows`.
pub(crate) fn positions(rows: &RecordBatch) -> Result<Vec<Pos>> {
    let pos = rows.column_by_name("_pos").and_then(|p| p.as_list_opt::<i32>());
    Pos::from_arrow(pos.ok_or_else(|| Error::Corrupt("rows without _pos".into()))?)
}

/// The `packs` row of pack file `f` of `table_id` (`None`: a client blob's).
pub(crate) fn pack_row(table_id: Option<TableId>, f: &fg_model::part::PackFile) -> fg_model::fleet::Pack {
    let (id, size, tail_start, tail_end) = (f.id, f.size, f.tail.start, f.tail.end);
    fg_model::fleet::Pack { id, table_id, size, tail_start, tail_end, version: 0 }
}
