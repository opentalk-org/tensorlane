use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, LargeListArray, ListArray, RecordBatch, StructArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use fg_core::{Error, Result};

use crate::columns::null_column;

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

/// One schema for several batches, unifying the types of equally named columns. A column
/// some batches lack is nullable: they align to it with NULLs.
pub fn unify_schemas(schemas: &[SchemaRef]) -> Result<SchemaRef> {
    let mut fields: Vec<Field> = Vec::new();
    for s in schemas {
        for f in s.fields() {
            match fields.iter_mut().find(|g| g.name() == f.name()) {
                None => fields.push(f.as_ref().clone()),
                Some(g) => {
                    let t = unify(g.data_type(), f.data_type()).ok_or_else(|| mismatch(f, g))?;
                    *g = g.clone().with_data_type(t).with_nullable(true);
                }
            }
        }
    }
    for g in &mut fields {
        if schemas.iter().any(|s| s.field_with_name(g.name()).is_err()) {
            *g = g.clone().with_nullable(true);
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
        _ => {
            let opts = CastOptions {
                safe: false,
                ..Default::default()
            };
            cast_with_options(a, to, &opts).map_err(Error::storage)
        }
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
                    // Stored first: the stored type keeps its nested field metadata.
                    if unify(f.data_type(), c.data_type()).as_ref() != Some(f.data_type()) {
                        return Err(mismatch(&new, f));
                    }
                    cast_unified(c, f.data_type())
                        .map_err(|e| Error::Storage(format!("column {}: {e}", f.name())))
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
