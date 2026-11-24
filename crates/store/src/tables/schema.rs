use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, LargeListArray, ListArray, RecordBatch, StructArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use fg_core::{Error, Result};

use crate::tables::columns::null_column;

/// The type a column takes when values of types `a` and `b` meet, across batches or
/// commits (the type-unification rule): equal types stay; NULL adopts the other type;
/// integers widen to Int64 and meet floats as Float64; struct fields are the union of both
/// (a field one side lacks is NULL there); list elements unify. Anything else does not
/// unify (`None`).
pub fn unify(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    if a == b {
        return Some(a.clone());
    }
    let int = |t: &DataType| t.is_integer();
    let float = |t: &DataType| t.is_floating();
    Some(match (a, b) {
        (Null, t) | (t, Null) => t.clone(),
        (x, y) if int(x) && int(y) => Int64,
        (x, y) if (int(x) || float(x)) && (int(y) || float(y)) => Float64,
        (Utf8 | LargeUtf8 | Utf8View, Utf8 | LargeUtf8 | Utf8View) => Utf8,
        (Binary | LargeBinary, Binary | LargeBinary) => Binary,
        (Struct(fa), Struct(fb)) => {
            let mut fields: Vec<Field> = Vec::with_capacity(fa.len() + fb.len());
            for f in fa.iter() {
                let t = match fb.iter().find(|g| g.name() == f.name()) {
                    Some(g) => unify(f.data_type(), g.data_type())?,
                    None => f.data_type().clone(),
                };
                fields.push(Field::new(f.name(), t, true).with_metadata(f.metadata().clone()));
            }
            for g in fb.iter() {
                if !fa.iter().any(|f| f.name() == g.name()) {
                    fields.push(g.as_ref().clone().with_nullable(true));
                }
            }
            Struct(Fields::from(fields))
        }
        (List(x), List(y)) | (List(x), LargeList(y)) | (LargeList(x), List(y)) => List(Arc::new(
            Field::new(x.name(), unify(x.data_type(), y.data_type())?, true),
        )),
        (LargeList(x), LargeList(y)) => LargeList(Arc::new(Field::new(
            x.name(),
            unify(x.data_type(), y.data_type())?,
            true,
        ))),
        _ => return None,
    })
}

/// `a` at type `to` where the parts whose types do not unify hold only NULLs (a column
/// that was None in every row so far, an empty list), else `None`. Struct fields of `a`
/// missing from `to` must be all NULL too.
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
            let dropped_null = from.iter().enumerate().all(|(i, f)| {
                fields.find(f.name()).is_some() || s.column(i).null_count() == s.len()
            });
            if !dropped_null {
                return None;
            }
            let cols = fields
                .iter()
                .map(|f| match s.column_by_name(f.name()) {
                    Some(c) => adopt(c, f.data_type()),
                    None => Some(null_column(f.data_type(), a.len())),
                })
                .collect::<Option<Vec<_>>>()?;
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
        _ if unify(a.data_type(), to).as_ref() == Some(to) => cast_unified(a, to).ok(),
        _ => None,
    }
}

/// The type a stored column takes for values of type `new` that do not unify with it, when
/// the stored values are NULL where the types conflict (`adopt`): `new` at the conflicts,
/// struct fields of both, list elements recursively.
pub fn widened(stored: &DataType, new: &DataType) -> DataType {
    use DataType::*;
    if let Some(t) = unify(stored, new) {
        return t;
    }
    match (stored, new) {
        (Struct(fa), Struct(fb)) => {
            let mut fields: Vec<Field> = Vec::new();
            for f in fa.iter() {
                let t = match fb.iter().find(|g| g.name() == f.name()) {
                    Some(g) => widened(f.data_type(), g.data_type()),
                    None => f.data_type().clone(),
                };
                fields.push(Field::new(f.name(), t, true).with_metadata(f.metadata().clone()));
            }
            for g in fb.iter() {
                if !fa.iter().any(|f| f.name() == g.name()) {
                    fields.push(g.as_ref().clone().with_nullable(true));
                }
            }
            Struct(Fields::from(fields))
        }
        (List(x), List(y)) => List(Arc::new(
            Field::new(x.name(), widened(x.data_type(), y.data_type()), true)
                .with_metadata(y.metadata().clone()),
        )),
        _ => new.clone(),
    }
}

/// The first column of one name in `a` and `b`, a user column (not `_*` or `__fg_*`), whose
/// types do not unify, with both types. A column with no values yet takes any type.
pub fn type_conflict(a: &Schema, b: &Schema) -> Option<(String, DataType, DataType)> {
    a.fields().iter().find_map(|f| {
        let g = b.field_with_name(f.name()).ok()?;
        let conflict = !f.name().starts_with('_')
            && !f.metadata().contains_key(NO_VALUES)
            && !g.metadata().contains_key(NO_VALUES)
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

/// One schema for several batches, unifying the types of equally named columns.
pub fn unify_schemas(schemas: &[SchemaRef]) -> Result<SchemaRef> {
    let mut fields: Vec<Field> = Vec::new();
    for s in schemas {
        for f in s.fields() {
            match fields.iter_mut().find(|g| g.name() == f.name()) {
                None => fields.push(f.as_ref().clone()),
                Some(g) => {
                    // Where only NULLs conflict, `align_to_schema` adopts them; real
                    // conflicts fail there.
                    let t = widened(g.data_type(), f.data_type());
                    *g = g.clone().with_data_type(t).with_nullable(true);
                }
            }
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn mismatch(new: &Field, stored: &Field) -> Error {
    Error::Storage(format!(
        "column {} has type {} but the table stores {}",
        new.name(),
        new.data_type(),
        stored.data_type()
    ))
}

/// Cast `a` to `to`, where `to` is a unified type of `a`'s: struct fields by name (missing
/// fields NULL), list elements recursively, scalars by Arrow's cast.
pub fn cast_unified(a: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    if a.data_type() == to {
        return Ok(a.clone());
    }
    if a.data_type() == &DataType::Null {
        return Ok(null_column(to, a.len()));
    }
    match (a.data_type(), to) {
        (DataType::Struct(_), DataType::Struct(fields)) => {
            let s = a.as_struct();
            let cols = fields
                .iter()
                .map(|f| match s.column_by_name(f.name()) {
                    Some(c) => cast_unified(c, f.data_type()),
                    None => Ok(null_column(f.data_type(), a.len())),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(
                StructArray::try_new(fields.clone(), cols, s.nulls().cloned())
                    .map_err(Error::storage)?,
            ))
        }
        (DataType::List(_), DataType::List(f)) => {
            let l = a.as_list::<i32>();
            let values = cast_unified(l.values(), f.data_type())?;
            Ok(Arc::new(
                ListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(Error::storage)?,
            ))
        }
        (DataType::LargeList(_), DataType::LargeList(f)) => {
            let l = a.as_list::<i64>();
            let values = cast_unified(l.values(), f.data_type())?;
            Ok(Arc::new(
                LargeListArray::try_new(f.clone(), l.offsets().clone(), values, l.nulls().cloned())
                    .map_err(Error::storage)?,
            ))
        }
        (from, to) if from.is_integer() && to.is_floating() => {
            let ints = arrow::compute::cast(a, &DataType::Int64).map_err(Error::storage)?;
            let ints = ints.as_primitive::<arrow::datatypes::Int64Type>();
            if let Some(v) = ints.iter().flatten().find(|v| v.unsigned_abs() > 1 << 53) {
                return Err(Error::Storage(format!(
                    "the integer {v} is beyond 2**53 in a column that also holds floats, so \
                     Float64 would not hold it exactly; give the column one type"
                )));
            }
            cast_with_options(a, to, &CastOptions::default()).map_err(Error::storage)
        }
        _ => {
            let opts = CastOptions {
                safe: false,
                ..Default::default()
            };
            cast_with_options(a, to, &opts).map_err(Error::storage)
        }
    }
}

/// Field metadata of a column that has been None in every row so far (stored as Utf8).
pub const NO_VALUES: &str = "fg.none";

/// What a column's Python values are, from its `fg.*` field metadata (a uuid, an enum, a
/// tuple, a pickle, ...; `plain` without): two commits of a column must agree, or decoding
/// would read one kind as the other.
pub(crate) fn kind_of(f: &Field) -> String {
    let mut marks: Vec<String> = f
        .metadata()
        .iter()
        .filter(|(k, _)| k.starts_with("fg.") && k.as_str() != NO_VALUES)
        .map(|(k, v)| format!("{k}={v}"))
        .collect();
    marks.sort();
    match marks.is_empty() {
        true => "plain".into(),
        false => marks.join(" "),
    }
}

/// Reorder, null-fill and cast `batch` to `target`. Columns of `batch` missing from
/// `target` are an error (add them to the dataset first). A type that does not unify with
/// the stored one is an error naming the column.
pub fn align_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema().as_ref() == target.as_ref() {
        return Ok(batch.clone());
    }
    for f in batch.schema().fields() {
        if target.field_with_name(f.name()).is_err() {
            return Err(Error::Storage(format!(
                "column {} is not in the table schema",
                f.name()
            )));
        }
    }
    let n = batch.num_rows();
    let cols = target
        .fields()
        .iter()
        .map(|f| -> Result<ArrayRef> {
            match batch.column_by_name(f.name()) {
                None => Ok(null_column(f.data_type(), n)),
                Some(c) => {
                    let new = batch.schema().field_with_name(f.name()).unwrap().clone();
                    if c.null_count() < c.len()
                        && !f.metadata().contains_key(NO_VALUES)
                        && kind_of(&new) != kind_of(f)
                    {
                        return Err(Error::Storage(format!(
                            "column {} holds {} values but the table stores {} values",
                            f.name(),
                            kind_of(&new),
                            kind_of(f)
                        )));
                    }
                    // Stored first: the stored type keeps its nested field metadata.
                    if unify(f.data_type(), c.data_type()).as_ref() == Some(f.data_type()) {
                        return cast_unified(c, f.data_type())
                            .map_err(|e| Error::Storage(format!("column {}: {e}", f.name())));
                    }
                    adopt(c, f.data_type()).ok_or_else(|| mismatch(&new, f))
                }
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(target.fields().clone())), cols)
        .map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use arrow::array::{Float64Array, Int64Array};
    use arrow::datatypes::Field;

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
        let l = |t: DataType| List(Arc::new(Field::new("item", t, true)));
        assert_eq!(unify(&l(Null), &l(a.clone())), Some(l(a)));
    }

    #[test]
    fn structs_cast_by_name_with_missing_fields_null() {
        use DataType::*;
        let narrow = StructArray::try_new(
            Fields::from(vec![Field::new("step", Int64, true)]),
            vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef],
            None,
        )
        .unwrap();
        let wide = st(&[("loss", Float64), ("step", Int64)]);
        let out = cast_unified(&(Arc::new(narrow) as ArrayRef), &wide).unwrap();
        let s = out.as_struct();
        assert_eq!(s.column(0).null_count(), 2);
        assert_eq!(
            s.column(1)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(1),
            2
        );
    }
}
