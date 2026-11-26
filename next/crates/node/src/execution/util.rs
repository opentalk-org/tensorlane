//! Small Arrow helpers shared by the stages, the `_pos` helpers of spec 3.35, and the one
//! spill file of edges, reorder buffers and the publish spill (spec 7.3).

use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
    UInt32Array, UInt64Array, new_null_array,
};
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use fg_core::{Error, Result};
use fg_store::disk::BlockCache;
use fg_store::tables::columns::pos_values;
use fg_store::tables::schema::{adopt, cast_unified, unify as unify_types, widened};

/// Logical memory size of `batch`'s own rows (without overcounting shared parent/IPC buffers).
pub fn batch_bytes(b: &RecordBatch) -> usize {
    b.columns()
        .iter()
        .map(|c| c.to_data().get_slice_memory_size().unwrap_or(0))
        .sum()
}

/// Zero-copy schema metadata replacement (Arrow 58's `RecordBatch::with_schema` rejects removing
/// or modifying metadata keys).
pub fn replace_schema(batch: RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, batch.columns().to_vec(), &options)
        .map_err(Error::storage)
}

/// Columns that are not user data in a stage batch: system (`_x`), internal (`__fg_x`) and
/// unnamed computed columns (`~node`).
pub fn is_user_column(name: &str) -> bool {
    !name.starts_with('_') && !name.starts_with('~')
}

pub fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    match batch.column_by_name(name) {
        None => vec![None; batch.num_rows()],
        Some(c) => {
            let c = cast(c, &DataType::Utf8).expect("string cast");
            let s = c.as_string::<i32>();
            (0..s.len())
                .map(|i| (!s.is_null(i)).then(|| s.value(i).to_string()))
                .collect()
        }
    }
}

/// `_pos` of each row as its whole list (spec 3.35); empty when the batch has no `_pos`.
pub fn positions(batch: &RecordBatch) -> Vec<Vec<i64>> {
    let Some(c) = batch.column_by_name("_pos") else {
        return vec![Vec::new(); batch.num_rows()];
    };
    let l = c.as_list::<i32>();
    (0..l.len())
        .map(|i| pos_values(l.value(i).as_ref()))
        .collect()
}

pub type Metadata = std::collections::HashMap<String, String>;

/// A column of the batch, following struct fields, with the field metadata the client needs
/// to rebuild its values.
pub fn extract(batch: &RecordBatch, column: &str, fields: &[String]) -> (ArrayRef, Metadata) {
    let schema = batch.schema();
    let (mut a, mut meta) = match schema.index_of(column) {
        Ok(i) => (batch.column(i).clone(), schema.field(i).metadata().clone()),
        Err(_) => (
            new_null_array(&DataType::Null, batch.num_rows()),
            Metadata::new(),
        ),
    };
    for f in fields {
        let next = match (a.as_struct_opt(), a.data_type()) {
            (Some(s), DataType::Struct(fs)) => fs
                .iter()
                .position(|x| x.name() == f)
                .map(|i| (s.column(i).clone(), fs[i].metadata().clone())),
            _ => None,
        };
        (a, meta) =
            next.unwrap_or_else(|| (new_null_array(&DataType::Null, a.len()), Metadata::new()));
    }
    (a, meta)
}

/// The row's user columns as one struct (a table passed to a plain parameter). Computed
/// columns of the table are not part of the record, so adding one changes no cell key.
pub fn row_struct(batch: &RecordBatch, computed: &[String]) -> Result<ArrayRef> {
    let schema = batch.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (f, c) in schema.fields().iter().zip(batch.columns()) {
        if is_user_column(f.name())
            && f.data_type() != &DataType::Null
            && !computed.contains(f.name())
        {
            fields.push(f.as_ref().clone().with_nullable(true));
            cols.push(c.clone());
        }
    }
    if fields.is_empty() {
        return Ok(new_null_array(
            &DataType::Struct(Fields::empty()),
            batch.num_rows(),
        ));
    }
    Ok(Arc::new(
        StructArray::try_new(Fields::from(fields), cols, None).map_err(Error::storage)?,
    ))
}

/// Replace (or append) a column; `metadata` keeps how the client rebuilds values.
pub fn set_column(
    batch: &RecordBatch,
    name: &str,
    array: ArrayRef,
    metadata: std::collections::HashMap<String, String>,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    let mut cols = batch.columns().to_vec();
    let field = Field::new(name, array.data_type().clone(), true).with_metadata(metadata);
    match schema.index_of(name) {
        Ok(i) => {
            fields[i] = field;
            cols[i] = array;
        }
        Err(_) => {
            fields.push(field);
            cols.push(array);
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)
}

/// The `SEED` column of the rows `idx` of a batch whose cell keys are `keys`.
pub fn seeds(keys: &[fg_core::Key], idx: &[u32]) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(idx.iter().map(|i| {
        keys.get(*i as usize)
            .map(fg_protocol::seed)
            .unwrap_or(*i as u64)
    })))
}

pub fn take_rows(batch: &RecordBatch, idx: &[u32]) -> Result<RecordBatch> {
    if let Some(first) = consecutive(idx) {
        return Ok(batch.slice(first, idx.len()));
    }
    let idx = UInt32Array::from(idx.to_vec());
    let cols = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &idx, None).map_err(Error::storage))
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), cols).map_err(Error::storage)
}

/// The values of `a` at `idx`, like `take_rows` for one array.
pub fn take_values(a: &ArrayRef, idx: &[u32]) -> Result<ArrayRef> {
    if let Some(first) = consecutive(idx) {
        return Ok(a.slice(first, idx.len()));
    }
    take(a.as_ref(), &UInt32Array::from(idx.to_vec()), None).map_err(Error::storage)
}

/// Consecutive rows are a slice: no copy (all misses of a batch, the common case).
fn consecutive(idx: &[u32]) -> Option<usize> {
    let &first = idx.first()?;
    idx.windows(2)
        .all(|w| w[1] == w[0] + 1)
        .then_some(first as usize)
}

/// `a` at `dt`, a type from [`common_type`] (NULL arrays become typed nulls): struct fields
/// by name, missing fields NULL (the unification rule of fg-store).
pub fn cast_to(a: &ArrayRef, dt: &DataType) -> Result<ArrayRef> {
    if a.data_type() == dt {
        return Ok(a.clone());
    }
    if a.data_type() == &DataType::Null || a.null_count() == a.len() {
        return Ok(new_null_array(dt, a.len()));
    }
    let fail = |e: String| {
        Error::Storage(format!(
            "cannot store a {} value in a {dt} column{e}",
            a.data_type()
        ))
    };
    if unify_types(a.data_type(), dt).as_ref() == Some(dt) {
        return cast_unified(a, dt).map_err(|e| fail(format!(": {}", e.text())));
    }
    adopt(a, dt).ok_or_else(|| fail(String::new()))
}

/// The column type for pieces of one column: their types unified, or where only NULL parts
/// conflict, the type those parts adopt (`widened`).
pub fn common_type(pieces: &[&ArrayRef]) -> DataType {
    let mut typed = pieces
        .iter()
        .filter(|p| p.data_type() != &DataType::Null && p.null_count() < p.len())
        .map(|p| p.data_type());
    let Some(first) = typed.next() else {
        return pieces
            .iter()
            .find(|p| p.data_type() != &DataType::Null)
            .map(|p| p.data_type().clone())
            .unwrap_or(DataType::Null);
    };
    typed.fold(first.clone(), |t, d| {
        unify_types(&t, d).unwrap_or_else(|| widened(&t, d))
    })
}

pub fn str_array(v: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(v))
}

/// Quote a string for a Lance / DataFusion predicate.
pub fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Bring batches with different user columns to one schema: the union of their columns,
/// each with the common type (missing columns are null).
pub fn unify(batches: &[RecordBatch]) -> Result<Vec<RecordBatch>> {
    if batches.len() <= 1 || batches.iter().skip(1).all(|b| b.schema() == batches[0].schema()) {
        return Ok(batches.to_vec());
    }
    let mut names: Vec<String> = Vec::new();
    for b in batches {
        for f in b.schema().fields() {
            if !names.contains(f.name()) {
                names.push(f.name().clone());
            }
        }
    }
    let mut fields = Vec::new();
    for n in &names {
        let cols: Vec<&ArrayRef> = batches.iter().filter_map(|b| b.column_by_name(n)).collect();
        let dt = common_type(&cols);
        let meta = batches
            .iter()
            .filter_map(|b| {
                b.schema()
                    .field_with_name(n)
                    .ok()
                    .map(|f| f.metadata().clone())
            })
            .find(|m| !m.is_empty())
            .unwrap_or_default();
        fields.push(Field::new(n, dt, true).with_metadata(meta));
    }
    let schema = Arc::new(Schema::new(fields));
    batches
        .iter()
        .map(|b| {
            let cols = schema
                .fields()
                .iter()
                .map(|f| match b.column_by_name(f.name()) {
                    Some(c) => cast_to(c, f.data_type()),
                    None => Ok(new_null_array(f.data_type(), b.num_rows())),
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), cols).map_err(Error::storage)
        })
        .collect()
}

/// Rows picked from several same-schema batches, in the given order.
pub fn gather(batches: &[RecordBatch], order: &[(usize, usize)]) -> Result<RecordBatch> {
    let schema = batches[0].schema();
    let cols = (0..schema.fields().len())
        .map(|c| {
            let arrays: Vec<&dyn Array> = batches.iter().map(|b| b.column(c).as_ref()).collect();
            arrow::compute::interleave(&arrays, order).map_err(Error::storage)
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(schema, cols).map_err(Error::storage)
}

pub fn u32s(batch: &RecordBatch, name: &str) -> Vec<Option<u32>> {
    match batch.column_by_name(name) {
        None => vec![None; batch.num_rows()],
        Some(c) => {
            let c = cast(c, &DataType::UInt32).expect("u32 cast");
            let p = c.as_primitive::<arrow::datatypes::UInt32Type>();
            (0..p.len())
                .map(|i| (!p.is_null(i)).then(|| p.value(i)))
                .collect()
        }
    }
}

/// P⁺, the end of P's children range: P with its last element + 1 (spec 5.19).
pub fn pos_after(p: &[i64]) -> Vec<i64> {
    let mut out = p.to_vec();
    if let Some(last) = out.last_mut() {
        *last += 1;
    }
    out
}

/// The one values-back-in-row-order helper (spec 7.3): `parts` of (row indices, values) of
/// `n` rows become one array in row order; rows no part names are NULL.
pub fn scatter(n: usize, parts: Vec<(Vec<u32>, ArrayRef)>) -> Result<ArrayRef> {
    let pieces: Vec<&ArrayRef> = parts.iter().map(|(_, a)| a).collect();
    let dt = common_type(&pieces);
    let mut arrays: Vec<ArrayRef> = parts
        .iter()
        .map(|(_, a)| cast_to(a, &dt))
        .collect::<Result<_>>()?;
    let null = arrays.len();
    arrays.push(new_null_array(&dt, 1));
    let mut order = vec![(null, 0usize); n];
    for (p, (idx, a)) in parts.iter().enumerate() {
        if idx.len() != a.len() {
            return Err(Error::Storage(format!(
                "{} values for {} rows",
                a.len(),
                idx.len()
            )));
        }
        for (j, &row) in idx.iter().enumerate() {
            if let Some(slot) = order.get_mut(row as usize) {
                *slot = (p, j);
            }
        }
    }
    let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
    arrow::compute::interleave(&refs, &order).map_err(Error::storage)
}

/// The process's disk cache, whose `spill` directory holds every spill file (spec 5.3, 7.20).
static SPILL_CACHE: OnceLock<Arc<BlockCache>> = OnceLock::new();

/// Sets the disk cache spill files go under; the first call wins (`NodeRuntime::new`).
// plan gap: `edge(kind, budget)`, `ReorderBuffer::new(budget)` and `Inbox::new` get no
// `BlockCache`; there is one per process, so it is set here once.
pub fn set_spill_cache(cache: Arc<BlockCache>) {
    let _ = SPILL_CACHE.set(cache);
}

/// A new spill file under the process's spill directory, else the temp dir (unit tests).
pub(crate) fn spill_file() -> Result<SpillFile> {
    match SPILL_CACHE.get() {
        Some(c) => SpillFile::new(&c.dir("spill"), c),
        None => SpillFile::create(&std::env::temp_dir()),
    }
}

/// The one spill file of edges, reorder buffers and the publish spill (spec 7.3). A record is
/// `u32 header_len ‖ JSON header ‖ Arrow IPC`; the header holds a `Msg`'s kind and fragment,
/// or a publish's header. The file is truncated to 0 when nothing in it is live.
// plan gap: the signature's `reserved: Reserved` field is left out: `BlockCache::reserve` is
// async and needs `&Arc<BlockCache>`, `append` is sync, and `Reserved` cannot grow. The
// publisher reserves per spilled body itself (`PendingBody::Spilled.reserved`); edge and
// reorder spills are not counted against the disk budget (fg-store needs a sync
// `try_reserve` or `Reserved::grow` for that).
pub struct SpillFile {
    file: File,
    path: tempfile::TempPath,
    end: u64,
    live: u64,
    spans: std::collections::BTreeMap<u64, u64>,
}

impl SpillFile {
    /// Creates the file in `dir`.
    pub fn new(dir: &Path, cache: &BlockCache) -> Result<SpillFile> {
        let _ = cache;
        SpillFile::create(dir)
    }

    fn create(dir: &Path) -> Result<SpillFile> {
        std::fs::create_dir_all(dir)?;
        let (file, path) = tempfile::Builder::new()
            .prefix("fg-spill-")
            .tempfile_in(dir)?
            .into_parts();
        Ok(SpillFile {
            file,
            path,
            end: 0,
            live: 0,
            spans: std::collections::BTreeMap::new(),
        })
    }

    /// The file's path (for logs and tests).
    pub fn path(&self) -> PathBuf {
        self.path.to_path_buf()
    }

    /// Appends one record (header and batch); returns (offset, len).
    pub fn append(
        &mut self,
        header: &serde_json::Value,
        batch: &RecordBatch,
    ) -> Result<(u64, u64)> {
        if SPILL_CACHE.get().is_some_and(|c| c.full_of_pins()) {
            return Err(Error::Storage("spill disk budget is full".into()));
        }
        let head = serde_json::to_vec(header).map_err(Error::storage)?;
        let mut body = Vec::with_capacity(4 + head.len() + batch.get_array_memory_size());
        body.extend_from_slice(&(head.len() as u32).to_le_bytes());
        body.extend_from_slice(&head);
        {
            let mut w =
                StreamWriter::try_new(&mut body, &batch.schema()).map_err(Error::storage)?;
            w.write(batch).map_err(Error::storage)?;
            w.finish().map_err(Error::storage)?;
        }
        let at = self.end;
        self.file.write_all_at(&body, at)?;
        let len = body.len() as u64;
        self.end += len;
        self.live += len;
        self.spans.insert(at, len);
        Ok((at, len))
    }

    /// Reads the record at (offset, len) back.
    pub fn read(&self, offset: u64, len: u64) -> Result<(serde_json::Value, RecordBatch)> {
        let mut buf = vec![0u8; len as usize];
        self.file.read_exact_at(&mut buf, offset)?;
        if buf.len() < 4 {
            return Err(Error::Storage("spill record too short".into()));
        }
        let hl = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
        if buf.len() < 4 + hl {
            return Err(Error::Storage("spill record header cut".into()));
        }
        let header: serde_json::Value =
            serde_json::from_slice(&buf[4..4 + hl]).map_err(Error::storage)?;
        let mut r = StreamReader::try_new(std::io::Cursor::new(&buf[4 + hl..]), None)
            .map_err(Error::storage)?;
        let batch = r
            .next()
            .ok_or_else(|| Error::Storage("empty spill record".into()))?
            .map_err(Error::storage)?;
        Ok((header, batch))
    }

    /// Frees one record and reclaims trailing space (truncating to 0 when nothing is live).
    pub fn free(&mut self, offset: u64, len: u64) {
        self.spans.remove(&offset);
        self.live = self.live.saturating_sub(len);
        let new_end = self
            .spans
            .last_key_value()
            .map_or(0, |(at, l)| at.saturating_add(*l));
        if new_end < self.end {
            if let Err(e) = self.file.set_len(new_end) {
                tracing::warn!("spill file {}: {e}", self.path.display());
            }
            self.end = new_end;
        }
    }

    /// Bytes of live records.
    pub fn live(&self) -> u64 {
        self.live
    }
}
// Deleted: `delete_ids` (`E/util.rs:207-227`): nodes delete only through `PosRange` parts (spec 5.20).

#[cfg(test)]
mod tests {
    use arrow::array::Int64Array;

    use super::*;

    #[test]
    fn scatter_puts_values_back_in_row_order_and_nulls_the_rest() {
        let a: ArrayRef = Arc::new(Int64Array::from(vec![10, 30]));
        let b: ArrayRef = Arc::new(Int64Array::from(vec![20]));
        let out = scatter(4, vec![(vec![0, 2], a), (vec![1], b)]).unwrap();
        let v = out.as_primitive::<arrow::datatypes::Int64Type>();
        assert_eq!((v.value(0), v.value(1), v.value(2)), (10, 20, 30));
        assert!(v.is_null(3));
    }

    #[test]
    fn a_spill_file_reads_back_its_records_and_empties_when_all_are_freed() {
        let mut f = SpillFile::create(&std::env::temp_dir()).unwrap();
        let b =
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
                .unwrap();
        let (o1, l1) = f.append(&serde_json::json!({"k": 1}), &b).unwrap();
        let (o2, l2) = f.append(&serde_json::json!({"k": 2}), &b).unwrap();
        let (h, back) = f.read(o2, l2).unwrap();
        assert_eq!(h["k"], 2);
        assert_eq!(back.num_rows(), 2);
        f.free(o1, l1);
        assert!(f.live() > 0);
        f.free(o2, l2);
        assert_eq!(f.live(), 0);
        assert_eq!(std::fs::metadata(f.path()).unwrap().len(), 0);
    }

    #[test]
    fn pos_after_raises_the_last_element() {
        assert_eq!(pos_after(&[3, 4]), vec![3, 5]);
    }
}
