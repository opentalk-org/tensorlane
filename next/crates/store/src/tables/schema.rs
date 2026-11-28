//! Types: unification, casts, value kinds (spec 5.12-5.17).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, LargeListArray, ListArray, RecordBatch, StructArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use fg_core::{Error, Result};
use fg_protocol::WireDataFile;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance_file::version::ConcreteFileVersion;

use crate::lance_err;
use crate::layout::Store;
use crate::tables::columns::null_column;

/// Field metadata of a column that has been None in every row so far (stored as Utf8).
pub const NO_VALUES: &str = "fg.none";

/// The type a column takes when values of types `a` and `b` meet (spec 5.12): equal types
/// stay; NULL adopts the other type; integers widen to Int64 and meet floats as Float64;
/// struct fields are the union of both; list elements unify. Anything else is `None`.
pub fn unify(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    if a == b {
        return Some(a.clone());
    }
    let num = |t: &DataType| t.is_integer() || t.is_floating();
    let elem = |x: &FieldRef, y: &FieldRef| {
        unify(x.data_type(), y.data_type())
            .map(|t| Arc::new(Field::new(x.name(), t, true).with_metadata(x.metadata().clone())))
    };
    Some(match (a, b) {
        (Null, t) | (t, Null) => t.clone(),
        (x, y) if x.is_integer() && y.is_integer() => Int64,
        (x, y) if num(x) && num(y) => Float64,
        (Utf8 | Utf8View, Utf8 | Utf8View) => Utf8,
        (Utf8 | Utf8View, LargeUtf8) | (LargeUtf8, Utf8 | Utf8View) => LargeUtf8,
        (Binary, LargeBinary) | (LargeBinary, Binary) => LargeBinary,
        (Struct(fa), Struct(fb)) => union_struct(fa, fb, unify)?,
        (List(x), List(y)) => List(elem(x, y)?),
        (List(x), LargeList(y)) | (LargeList(x), List(y)) | (LargeList(x), LargeList(y)) => {
            LargeList(elem(x, y)?)
        }
        _ => return None,
    })
}

/// Struct fields by name: `fa`'s fields, met with `fb`'s of the same name by `meet`, then
/// `fb`'s new ones (nullable); None when `meet` refuses one.
fn union_struct(
    fa: &Fields,
    fb: &Fields,
    meet: impl Fn(&DataType, &DataType) -> Option<DataType>,
) -> Option<DataType> {
    let mut fields = fa
        .iter()
        .map(|f| {
            let t = fb
                .find(f.name())
                .map_or(Some(f.data_type().clone()), |(_, g)| {
                    meet(f.data_type(), g.data_type())
                })?;
            Some(Field::new(f.name(), t, true).with_metadata(f.metadata().clone()))
        })
        .collect::<Option<Vec<_>>>()?;
    fields.extend(
        fb.iter()
            .filter(|g| fa.find(g.name()).is_none())
            .map(|g| g.as_ref().clone().with_nullable(true)),
    );
    Some(DataType::Struct(Fields::from(fields)))
}

/// `a` at type `to` where the parts whose types do not unify hold only NULLs, else `None`.
pub fn adopt(a: &ArrayRef, to: &DataType) -> Option<ArrayRef> {
    if a.data_type() == to {
        return Some(a.clone());
    }
    if a.null_count() == a.len() {
        return Some(null_column(to, a.len()));
    }
    match (a.data_type(), to) {
        (DataType::Struct(from), DataType::Struct(fields)) => {
            let s = a.as_struct();
            if !from.iter().enumerate().all(|(i, f)| {
                fields.find(f.name()).is_some() || s.column(i).null_count() == s.len()
            }) {
                return None;
            }
            let adopt_child = |f: &FieldRef| {
                s.column_by_name(f.name()).map_or_else(
                    || Some(null_column(f.data_type(), a.len())),
                    |c| adopt(c, f.data_type()),
                )
            };
            let cols = fields.iter().map(adopt_child).collect::<Option<Vec<_>>>()?;
            Some(Arc::new(
                StructArray::try_new(fields.clone(), cols, s.nulls().cloned()).ok()?,
            ))
        }
        (DataType::List(_), DataType::List(f)) => {
            let l = a.as_list::<i32>();
            let values = adopt(l.values(), f.data_type())?;
            Some(Arc::new(
                ListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned())
                    .ok()?,
            ))
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let l = a.as_list::<i64>();
            let values = adopt(l.values(), f.data_type())?;
            Some(Arc::new(
                LargeListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned())
                    .ok()?,
            ))
        }
        (DataType::List(_), DataType::LargeList(f)) => {
            let l = a.as_list::<i32>();
            let values = adopt(l.values(), f.data_type())?;
            let offsets = arrow::buffer::OffsetBuffer::new(
                l.offsets()
                    .iter()
                    .map(|&o| o as i64)
                    .collect::<Vec<_>>()
                    .into(),
            );
            Some(Arc::new(
                LargeListArray::try_new(f.clone(), offsets, values, l.nulls().cloned()).ok()?,
            ))
        }
        _ if unify(a.data_type(), to).as_ref() == Some(to) => cast_unified(a, to).ok(),
        _ => None,
    }
}

/// The type a stored column takes for values of type `new` that do not unify with it, when
/// the stored values are NULL where the types conflict (`adopt`).
pub fn widened(stored: &DataType, new: &DataType) -> DataType {
    use DataType::*;
    if let Some(t) = unify(stored, new) {
        return t;
    }
    match (stored, new) {
        (Struct(fa), Struct(fb)) => {
            union_struct(fa, fb, |a, b| Some(widened(a, b))).unwrap_or_else(|| new.clone())
        }
        (List(x), List(y)) => List(Arc::new(
            Field::new(x.name(), widened(x.data_type(), y.data_type()), true)
                .with_metadata(y.metadata().clone()),
        )),
        _ => new.clone(),
    }
}

/// True when a column carries no typed values yet (either marked `fg.none` or Arrow `Null`).
pub fn is_no_values(f: &Field) -> bool {
    f.metadata().contains_key(NO_VALUES) || f.data_type() == &DataType::Null
}

/// The first column `unify_part(.., &[])` refuses, as (column, a's type, b's type): a user
/// column (not `_*`) of one name in both whose types do not unify; a column with no values
/// yet (`fg.none` or `Null`) takes any type.
pub fn type_conflict(a: &Schema, b: &Schema) -> Option<(String, DataType, DataType)> {
    a.fields().iter().find_map(|f| {
        let g = b.field_with_name(f.name()).ok()?;
        let conflict = !f.name().starts_with('_')
            && !is_no_values(f)
            && !is_no_values(g)
            && unify(f.data_type(), g.data_type()).is_none();
        conflict.then(|| {
            (
                f.name().clone(),
                f.data_type().clone(),
                g.data_type().clone(),
            )
        })
    })
}

/// A `TypeConflict` whose table and column the caller does not know here; `align_to_schema`
/// and the callers that know them rebuild it with names.
fn conflict(table: &str, column: &str, detail: String) -> Error {
    Error::TypeConflict {
        table: table.to_string(),
        column: column.to_string(),
        detail,
    }
}

/// A cast's `TypeConflict` renamed to `column`, its detail behind `prefix`.
fn named(e: Error, column: &str, prefix: &str) -> Error {
    match e {
        Error::TypeConflict { detail, .. } => conflict("", column, format!("{prefix}{detail}")),
        e => e,
    }
}

/// Cast `a` to `to`, where `to` is a unified type of `a`'s: struct fields by name (missing
/// fields NULL), list elements recursively, scalars by Arrow's cast. Refuses an int beyond
/// 2^53 into Float64 and a value beyond Int64 (spec 5.12).
pub fn cast_unified(col: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if col.data_type() == to {
        return Ok(col.clone());
    }
    if col.data_type() == &DataType::Null {
        return Ok(null_column(to, col.len()));
    }
    match (col.data_type(), to) {
        (DataType::Struct(_), DataType::Struct(fields)) => cast_struct(col.as_struct(), fields),
        (DataType::List(_), DataType::List(f)) => {
            let l = col.as_list::<i32>();
            let values = cast_unified(l.values(), f.data_type())?;
            Ok(Arc::new(ListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned()).map_err(Error::storage)?))
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let l = col.as_list::<i64>();
            let values = cast_unified(l.values(), f.data_type())?;
            Ok(Arc::new(LargeListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned()).map_err(Error::storage)?))
        }
        (DataType::List(_), DataType::LargeList(f)) => {
            let l = col.as_list::<i32>();
            let values = cast_unified(l.values(), f.data_type())?;
            let offsets = arrow::buffer::OffsetBuffer::new(
                l.offsets()
                    .iter()
                    .map(|&o| o as i64)
                    .collect::<Vec<_>>()
                    .into(),
            );
            Ok(Arc::new(LargeListArray::try_new(f.clone(), offsets, values, l.nulls().cloned()).map_err(Error::storage)?))
        }
        (from, to) if from.is_integer() && to.is_floating() && !fits_f64(col.as_ref()) => Err(conflict("", "",
            "an integer beyond 2**53 is in a column that also holds floats, so Float64 would not \
             hold it exactly; give the column one type".to_string())),
        (from, to) if from.is_integer() && to.is_floating() => cast_with_options(col, to, &CastOptions::default()).map_err(Error::storage),
        _ => cast_with_options(col, to, &CastOptions { safe: false, ..Default::default() })
            .map_err(|e| conflict("", "", format!("a value does not fit {to}: {e}"))),
    }
}

/// Struct cast by name; missing children NULL.
fn cast_struct(s: &StructArray, to: &Fields) -> Result<ArrayRef> {
    let cast_child = |f: &FieldRef| {
        s.column_by_name(f.name()).map_or_else(
            || Ok(null_column(f.data_type(), s.len())),
            |c| cast_unified(c, f.data_type()),
        )
    };
    let cols = to.iter().map(cast_child).collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(
        StructArray::try_new(to.clone(), cols, s.nulls().cloned()).map_err(Error::storage)?,
    ))
}

/// Every integer of `a` is exact in Float64 (C8).
fn fits_f64(a: &dyn Array) -> bool {
    match a.data_type() {
        DataType::UInt64 => a
            .as_primitive::<arrow::datatypes::UInt64Type>()
            .iter()
            .flatten()
            .all(|v| v <= (1u64 << 53)),
        DataType::Int64 => a
            .as_primitive::<arrow::datatypes::Int64Type>()
            .iter()
            .flatten()
            .all(|v| v.unsigned_abs() <= (1u64 << 53)),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => true,
        _ => false,
    }
}

/// What a column's Python values are, from its `fg.*` field metadata (`plain` without).
pub(crate) fn kind_of(f: &Field) -> String {
    let mut marks: Vec<String> = f
        .metadata()
        .iter()
        .filter(|(k, _)| k.starts_with("fg.") && k.as_str() != NO_VALUES)
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    marks.sort();
    if marks.is_empty() {
        "plain".into()
    } else {
        marks.join(" ")
    }
}

/// The kind refusal for one column (spec 5.16), None when the kinds agree or either side
/// holds no values yet.
fn kind_mismatch(table: &str, new: &Field, stored: &Field) -> Option<Error> {
    if is_no_values(new) || is_no_values(stored) {
        return None;
    }
    let (k, s) = (kind_of(new), kind_of(stored));
    (k != s).then(|| {
        conflict(
            table,
            new.name(),
            format!(
                "column {} holds {k} values but the table stores {s} values",
                new.name()
            ),
        )
    })
}

/// Reorder, null-fill and cast `batch` to `target`; kinds checked first (spec 5.16). A
/// column missing from `target` or a type that does not unify is refused naming the column.
pub fn align_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema().as_ref() == target.as_ref() {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    if let Some(f) = schema
        .fields()
        .iter()
        .find(|f| target.field_with_name(f.name()).is_err())
    {
        return Err(Error::Storage(format!(
            "column {} is not in the table schema",
            f.name()
        )));
    }
    let align = |f: &FieldRef| -> Result<ArrayRef> {
        let Some(c) = batch.column_by_name(f.name()) else {
            return Ok(null_column(f.data_type(), batch.num_rows()));
        };
        let new = schema.field_with_name(f.name()).map_err(Error::storage)?;
        if c.null_count() < c.len()
            && let Some(e) = kind_mismatch("", new, f)
        {
            return Err(e);
        }
        // Stored first: the stored type keeps its nested field metadata.
        if unify(f.data_type(), c.data_type()).as_ref() == Some(f.data_type()) {
            return cast_unified(c, f.data_type())
                .map_err(|e| named(e, f.name(), &format!("column {}: ", f.name())));
        }
        adopt(c, f.data_type()).ok_or_else(|| {
            conflict(
                "",
                f.name(),
                format!(
                    "column {} has type {} but the table stores {}",
                    f.name(),
                    c.data_type(),
                    f.data_type()
                ),
            )
        })
    };
    let cols = target
        .fields()
        .iter()
        .map(align)
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(target.fields().clone())), cols)
        .map_err(Error::storage)
}

/// The `RecipeConflict` text for a column whose recipe output type does not unify with the
/// stored one.
pub fn recipe_conflict(table: &str, column: &str, stored: &DataType, new: &DataType) -> Error {
    Error::RecipeConflict(format!(
        "column {column} of {table} stores {stored}, the op returns {new}"
    ))
}

/// Spec 5.16 over two schemas: for every column of `new` with a stored counterpart, its
/// value kind equals the stored one unless either side is `fg.none`.
pub fn check_kinds(table: &str, stored: &Schema, new: &Schema) -> Result<()> {
    new.fields()
        .iter()
        .find_map(|f| kind_mismatch(table, f, stored.field_with_name(f.name()).ok()?))
        .map_or(Ok(()), Err)
}

/// What `unify_part` found: `schema` is head ∪ part (Arrow types, no field ids);
/// `new_fields` the new top-level columns and new struct children (new ids, Merge); `widen`
/// the top-level columns whose type changes, one `Maintenance::Widen` each.
pub struct Unified {
    pub schema: SchemaRef,
    pub new_fields: Vec<Field>,
    pub widen: Vec<Field>,
}

/// Spec 5.13-5.17 for one taken part: `head` (with the cycle's earlier parts) unified with
/// `part`, kinds by `check_kinds`. A column the part holds only NULLs of (`null_columns`)
/// is no conflict (spec 5.17). `new_fields` holds each new top-level column, and each
/// existing struct column that gains children, at its unified type.
pub fn unify_part(
    table: &str,
    head: &Schema,
    part: &Schema,
    null_columns: &[String],
) -> Result<Unified> {
    let mut fields: Vec<Field> = head.fields().iter().map(|f| f.as_ref().clone()).collect();
    let (mut new_fields, mut widen) = (Vec::new(), Vec::new());
    for f in part.fields() {
        let Some(i) = fields.iter().position(|g| g.name() == f.name()) else {
            new_fields.push(f.as_ref().clone().with_nullable(true));
            fields.push(f.as_ref().clone().with_nullable(true));
            continue;
        };
        let g = fields[i].clone();
        if null_columns.iter().any(|c| c == f.name()) || is_no_values(f) {
            continue;
        }
        if let Some(e) = kind_mismatch(table, f, &g) {
            return Err(e);
        }
        if is_no_values(&g) {
            // An `fg.none`/`Null` column getting its first typed values (spec 5.14): always record a
            // schema update (even when the incoming type is Utf8) so `fg.none` is cleared and
            // `fg.*` metadata (e.g. `fg.blob`, `fg.class`) is stored on the table schema.
            let mut meta = f.metadata().clone();
            meta.remove(NO_VALUES);
            let to = Field::new(g.name(), f.data_type().clone(), true).with_metadata(meta);
            widen.push(to.clone());
            fields[i] = to;
            continue;
        }
        let t = unify(g.data_type(), f.data_type()).ok_or_else(|| {
            conflict(
                table,
                f.name(),
                format!(
                    "column {} of {table} has type {} but the table stores {}",
                    f.name(),
                    f.data_type(),
                    g.data_type()
                ),
            )
        })?;
        if &t == g.data_type() {
            continue;
        }
        let to = g.clone().with_data_type(t).with_nullable(true);
        (if changes_existing(g.data_type(), to.data_type()) {
            &mut widen
        } else {
            &mut new_fields
        })
        .push(to.clone());
        fields[i] = to;
    }
    Ok(Unified {
        schema: Arc::new(Schema::new_with_metadata(fields, head.metadata().clone())),
        new_fields,
        widen,
    })
}

/// True when `new` changes the type of a path `old` already has (a widening), false when it
/// only adds struct children.
fn changes_existing(old: &DataType, new: &DataType) -> bool {
    match (old, new) {
        (DataType::Struct(a), DataType::Struct(b)) => a.iter().any(|f| {
            b.find(f.name())
                .is_none_or(|(_, g)| changes_existing(f.data_type(), g.data_type()))
        }),
        (DataType::List(a), DataType::List(b))
        | (DataType::LargeList(a), DataType::LargeList(b)) => {
            changes_existing(a.data_type(), b.data_type())
        }
        _ => old != new,
    }
}

// plan gap: `cast_file` has no table argument, so `file.path` is taken as the store-root
// path of the file (`tables/<t>.lance/data/<f>.lance`) with `fields`/`column_indices`
// filled (a committed file, or one `Committer::to_data_file` resolved); the new file's
// `WireDataFile.path` is relative to the table's `data/` like every node file. Its writes
// go through Lance's object store, not `Pipe<StorePut>`: the lance-file writer needs a
// `Writer`, and no plan item turns a Lance file into bytes for `disk::put_object`.

/// Reads a Lance v2.2 data file's own schema from its footer metadata (through `ds`'s
/// block-cached object store).
pub(crate) async fn read_file_schema(
    ds: &Dataset,
    path: &object_store::path::Path,
    file_size_bytes: u64,
) -> Result<lance_core::datatypes::Schema> {
    let os = ds.object_store(None).await.map_err(lance_err)?;
    let sched = lance_io::scheduler::ScanScheduler::new(
        os,
        lance_io::scheduler::SchedulerConfig::new(16 << 20),
    );
    let cached = lance_io::utils::CachedFileSize::new(file_size_bytes);
    let fsched = sched.open_file(path, &cached).await.map_err(lance_err)?;
    let meta = lance_file::reader::FileReader::read_all_metadata(&fsched)
        .await
        .map_err(lance_err)?;
    Ok((*meta.file_schema).clone())
}

/// Rewrites one data file with the columns of `to` cast to their types (GET the file's
/// ranges, cast, PUT a new file under `data/<uuid>.lance`); its `WireDataFile`, no field ids.
/// Reads and projects by the file's own schema (works even when `file.fields` is empty or
/// differs from the head schema) and preserves `to`'s field metadata (clearing `fg.none`).
pub async fn cast_file(store: &Store, file: &WireDataFile, to: &Schema) -> Result<WireDataFile> {
    let Some((dir, name)) = file.path.rsplit_once("/data/") else {
        return Err(Error::Storage(format!(
            "cast_file: {} is not a path under a table's data/",
            file.path
        )));
    };
    let ds = Arc::new(open_dir(store, dir).await?);
    let version = ConcreteFileVersion::from_data_file_numbers(
        file.file_major_version,
        file.file_minor_version,
    )
    .unwrap_or(ConcreteFileVersion::V2_2);
    let file_path = store.path(&format!("{dir}/data/{name}"));
    let mut file_schema = read_file_schema(&ds, &file_path, file.file_size_bytes).await?;
    file_schema.set_field_id(None);
    let (data_fields, data_col_indices) =
        lance_file::versions::data_file_columns(version, &file_schema);
    // If `file.fields` carried tombstones (-2), drop any top-level column whose slot is -2.
    let projection = if !file.fields.is_empty() && file.fields.len() == data_fields.len() {
        let live_ids: Vec<i32> = data_fields
            .iter()
            .zip(&file.fields)
            .filter(|(_, orig)| **orig >= 0)
            .map(|(fid, _)| *fid)
            .collect();
        file_schema.project_by_ids(&live_ids, true)
    } else {
        file_schema.clone()
    };
    let size = std::num::NonZero::new(file.file_size_bytes);
    let df = lance_table::format::DataFile::new(
        name,
        data_fields,
        data_col_indices,
        version,
        size,
        file.base_id,
    );
    let mut meta = lance_table::format::Fragment::new(u32::MAX as u64);
    meta.files = vec![df];
    let frag = lance::dataset::fragment::FileFragment::new(ds.clone(), meta.clone());
    meta.physical_rows = Some(frag.physical_rows().await.map_err(lance_err)?);
    let frag = lance::dataset::fragment::FileFragment::new(ds.clone(), meta);
    let reader = frag
        .open(
            &projection,
            lance::dataset::fragment::FragReadConfig::default(),
        )
        .await
        .map_err(lance_err)?;
    let parts: Vec<RecordBatch> = reader
        .read_all(1 << 16)
        .await
        .map_err(lance_err)?
        .buffered(1)
        .try_collect()
        .await
        .map_err(lance_err)?;
    let read_schema = Arc::new(Schema::from(&projection));
    let batch = arrow::compute::concat_batches(&read_schema, &parts).map_err(Error::storage)?;
    let (mut fields, mut cols) = (Vec::new(), Vec::new());
    for (f, c) in read_schema.fields().iter().zip(batch.columns()) {
        let Ok(t) = to.field_with_name(f.name()) else {
            fields.push(f.as_ref().clone());
            cols.push(c.clone());
            continue;
        };
        let cast_col = if c.null_count() == c.len() {
            null_column(t.data_type(), c.len())
        } else {
            cast_unified(c, t.data_type()).map_err(|e| named(e, f.name(), ""))?
        };
        cols.push(cast_col);
        let mut tmeta = t.metadata().clone();
        tmeta.remove(NO_VALUES);
        fields.push(Field::new(f.name(), t.data_type().clone(), true).with_metadata(tmeta));
    }
    let out = RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(Error::storage)?;
    write_lance(store, &ds, dir, out).await
}

/// One all-null one-column file of `rows` rows (`Widen` on a fragment that lacks the column,
/// or every fragment of an `fg.none` column).
pub async fn null_file(
    store: &Store,
    table: &str,
    field: &Field,
    rows: u64,
) -> Result<WireDataFile> {
    let uri = match (table, crate::system::system_table(table)) {
        ("blobs.lance", _) => store.blobs_uri(),
        (t, _) if t.starts_with("cache:") => store.cache_uri(&t["cache:".len()..]),
        (_, Some(s)) => store.system_uri(s),
        (t, None) => store.table_uri(t),
    };
    let dir = uri
        .strip_prefix(store.root.trim_end_matches('/'))
        .unwrap_or(&uri)
        .trim_start_matches('/');
    let ds = open_dir(store, dir).await?;
    let f = field.clone().with_nullable(true);
    let col = null_column(f.data_type(), rows as usize);
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![f])), vec![col]).map_err(Error::storage)?;
    write_lance(store, &ds, dir, batch).await
}

/// The latest version of the table at `dir` (relative to the root), through the store's
/// session and commit handler (the coordinator's handler answers it from memory).
async fn open_dir(store: &Store, dir: &str) -> Result<Dataset> {
    let uri = format!("{}/{dir}", store.root.trim_end_matches('/'));
    crate::tables::builder_at(store, &uri)
        .await?
        .load()
        .await
        .map_err(lance_err)
}

/// Writes `batch` as one Lance v2.2 file under `<dir>/data/<uuid>.lance`.
async fn write_lance(
    store: &Store,
    ds: &Dataset,
    dir: &str,
    batch: RecordBatch,
) -> Result<WireDataFile> {
    let name = format!("{}.lance", crate::new_uuid());
    let path = store.path(&format!("{dir}/data/{name}"));
    let objects = ds.object_store(None).await.map_err(lance_err)?;
    let writer = objects.create(&path).await.map_err(lance_err)?;
    let schema =
        lance_core::datatypes::Schema::try_from(batch.schema().as_ref()).map_err(lance_err)?;
    let mut w = lance_file::versions::create_writer(
        ConcreteFileVersion::V2_2,
        writer,
        schema,
        Default::default(),
    )
    .map_err(lance_err)?;
    w.write_batch(&batch).await.map_err(lance_err)?;
    let summary = w.finish().await.map_err(lance_err)?;
    let (major, minor) = ConcreteFileVersion::V2_2.to_data_file_numbers();
    let columns = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    Ok(WireDataFile {
        path: name,
        fields: Vec::new(),
        column_indices: Vec::new(),
        columns,
        file_major_version: major,
        file_minor_version: minor,
        file_size_bytes: summary.size_bytes,
        base_id: None,
    })
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int64Array};

    use super::*;

    #[test]
    fn widens_and_null_fills() {
        let target = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Float64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let b =
            RecordBatch::try_from_iter([("a", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
                .unwrap();
        let out = align_to_schema(&b, &target).unwrap();
        assert_eq!(
            out.column(0)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(1),
            2.0
        );
        assert_eq!(out.column(1).null_count(), 2);
    }

    fn st(fields: &[(&str, DataType)]) -> DataType {
        DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|(n, t)| Field::new(*n, t.clone(), true))
                .collect::<Vec<_>>(),
        ))
    }

    #[test]
    fn integers_meet_floats_only_where_float64_holds_them() {
        let ints = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        assert!(cast_unified(&ints(vec![1, -(1 << 53)]), &DataType::Float64).is_ok());
        let err = cast_unified(&ints(vec![1, (1 << 53) + 1]), &DataType::Float64).unwrap_err();
        assert!(err.to_string().contains("2**53"), "{err}");
    }

    #[test]
    fn unification_rule() {
        use DataType::*;
        assert_eq!(unify(&Null, &Utf8), Some(Utf8));
        assert_eq!(unify(&Int32, &Int64), Some(Int64));
        assert_eq!(unify(&Int64, &Float32), Some(Float64));
        assert_eq!(unify(&Utf8, &Int64), None);
        let a = st(&[("step", Int64), ("loss", Float64)]);
        let b = st(&[("step", Int64), ("lr", Float64), ("loss", Int64)]);
        assert_eq!(
            unify(&a, &b),
            Some(st(&[("step", Int64), ("loss", Float64), ("lr", Float64)]))
        );
    }

    #[test]
    fn a_part_adding_a_struct_child_is_a_new_field_and_int_to_float_widens() {
        use DataType::*;
        let head = Schema::new(vec![
            Field::new("s", st(&[("a", Int64)]), true),
            Field::new("x", Int64, true),
        ]);
        let part = Schema::new(vec![
            Field::new("s", st(&[("a", Int64), ("b", Utf8)]), true),
            Field::new("x", Float64, true),
            Field::new("y", Utf8, true),
        ]);
        let u = unify_part("t", &head, &part, &[]).unwrap();
        assert_eq!(
            u.new_fields
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            ["s", "y"]
        );
        assert_eq!(u.widen.len(), 1);
        assert_eq!(u.widen[0].data_type(), &Float64);
        let bad = Schema::new(vec![Field::new("x", Utf8, true)]);
        assert!(matches!(
            unify_part("t", &head, &bad, &[]),
            Err(Error::TypeConflict { .. })
        ));
        assert!(unify_part("t", &head, &bad, &["x".to_string()]).is_ok());
    }

    #[test]
    fn plain_null_column_accepts_fg_class_struct_and_widens() {
        use DataType::*;
        let head = Schema::new(vec![Field::new("fetched", Null, true)]);
        let mut meta = std::collections::HashMap::new();
        meta.insert("fg.class".into(), "pkg.mod:Fetched".into());
        let part = Schema::new(vec![
            Field::new("fetched", st(&[("ok", Boolean)]), true).with_metadata(meta.clone()),
        ]);
        let u = unify_part("q", &head, &part, &[]).unwrap();
        assert_eq!(u.widen.len(), 1);
        assert_eq!(u.widen[0].name(), "fetched");
        assert_eq!(u.widen[0].metadata(), &meta);
        assert!(type_conflict(&head, &part).is_none());
    }
}
