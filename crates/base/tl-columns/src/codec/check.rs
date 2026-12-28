//! Check Arrow arrays against declared logical types, including nested records,
//! lists, nullability and the canonical tensor layout.
use super::*;

/// The canonical layout of `tl_graph::tensor_layout`, with non-null
/// elements, identical to the worker and SQL representations.
pub(crate) fn tensor_type(args: &[String]) -> Result<D> {
    use tl_graph::TensorLayout as L;
    let child = |ty| Arc::new(arrow_schema::Field::new("item", ty, false));
    let item = |dtype| element(dtype).ok_or_else(|| Error::Schema("unknown tensor element".into()));
    Ok(match tl_graph::tensor_layout(args).ok_or_else(|| Error::Schema("invalid tensor type".into()))? {
        L::Values => D::List(child(D::Float64)),
        L::Dynamic(dtype) => D::Struct(
            vec![
                arrow_schema::Field::new("shape", D::List(child(D::UInt64)), false),
                arrow_schema::Field::new("values", D::List(child(item(dtype)?)), false),
            ]
            .into(),
        ),
        L::Fixed(dtype, width) => D::FixedSizeList(child(item(dtype)?), width),
    })
}

pub(super) fn element(dtype: &str) -> Option<D> {
    Some(match dtype {
        "f16" => D::Float16,
        "f32" => D::Float32,
        "f64" => D::Float64,
        "i8" => D::Int8,
        "i16" => D::Int16,
        "i32" => D::Int32,
        "i64" => D::Int64,
        "u8" => D::UInt8,
        "u16" => D::UInt16,
        "u32" => D::UInt32,
        "u64" => D::UInt64,
        "bool" => D::Boolean,
        _ => return None,
    })
}
pub(crate) fn compatible(ty: &TypeSpec, d: &D) -> bool {
    match (ty, d) {
        (TypeSpec::Nullable(t), d) => compatible(t, d),
        (TypeSpec::Int, D::Int64)
        | (TypeSpec::Float, D::Float64)
        | (TypeSpec::Str, D::Utf8)
        | (TypeSpec::Bool, D::Boolean)
        | (TypeSpec::Bytes | TypeSpec::Blob, D::Binary | D::FixedSizeBinary(52))
        | (TypeSpec::Timestamp, D::Timestamp(TimeUnit::Microsecond, _)) => true,
        (TypeSpec::List(t), D::List(f)) => compatible(t, f.data_type()),
        (TypeSpec::Record(_, fields), D::Struct(actual)) => {
            actual.len() == fields.len()
                && fields
                    .iter()
                    .zip(actual)
                    .all(|(f, a)| &f.name == a.name() && compatible(&f.ty, a.data_type()))
        }
        (TypeSpec::Tensor(args), D::List(item)) if args.is_empty() => item.data_type() == &D::Float64,
        (TypeSpec::Tensor(args), D::Struct(fields)) if args.len() == 1 && fields.len() == 2 => {
            let list = |i: usize, name: &str| {
                let field = &fields[i];
                if let D::List(item) = field.data_type()
                    && field.name() == name
                {
                    Some(item.data_type())
                } else {
                    None
                }
            };
            list(0, "shape") == Some(&D::UInt64)
                && list(1, "values").is_some_and(|ty| element(&args[0]).as_ref() == Some(ty))
        }
        (TypeSpec::Tensor(args), D::FixedSizeList(field, width)) if args.len() > 1 => {
            element(&args[0]).as_ref() == Some(field.data_type())
                && args[1..].iter().try_fold(1i32, |n, s| n.checked_mul(s.parse().ok()?).filter(|w| *w > 0))
                    == Some(*width)
        }
        _ => false,
    }
}
pub fn validate_values(ty: &TypeSpec, arr: &ArrayRef) -> Result<()> {
    if !compatible(ty, arr.data_type()) {
        return Err(Error::Schema(format!("column incompatible with {ty:?}")));
    }
    validate_visible(ty, arr)
}

fn validate_visible(ty: &TypeSpec, arr: &ArrayRef) -> Result<()> {
    if !matches!(ty, TypeSpec::Nullable(_)) && arr.null_count() > 0 {
        return Err(Error::Schema(format!("column incompatible with {ty:?}")));
    }
    let ty = match ty {
        TypeSpec::Nullable(t) => t.as_ref(),
        _ => ty,
    };
    match ty {
        TypeSpec::Record(_, fields) => {
            let records = arr.as_struct();
            for (field, child) in fields.iter().zip(records.columns()) {
                if let Some(mask) = records.nulls().filter(|n| n.null_count() > 0) {
                    for (start, end) in mask.valid_slices() {
                        validate_visible(&field.ty, &child.slice(start, end - start))?;
                    }
                } else {
                    validate_visible(&field.ty, child)?;
                }
            }
        }
        TypeSpec::List(item) => {
            let list = arr.as_list::<i32>();
            if list.null_count() == 0 {
                let offsets = list.value_offsets();
                let start = offsets[0] as usize;
                let end = offsets[list.len()] as usize;
                validate_visible(item, &list.values().slice(start, end - start))?;
            } else {
                for child in list.iter().flatten() {
                    validate_visible(item, &child)?;
                }
            }
        }
        TypeSpec::Tensor(args) if args.is_empty() => {
            let list = arr.as_list::<i32>();
            let offsets = list.value_offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            if list.values().slice(start, end - start).null_count() != 0 {
                return Err(Error::Schema("null element in tensor".into()));
            }
        }
        TypeSpec::Tensor(args) if args.len() == 1 => {
            let data = arr.as_struct();
            let shape = data.column(0).as_list::<i32>();
            let values = data.column(1).as_list::<i32>();
            for i in (0..data.len()).filter(|&i| data.is_valid(i)) {
                let dims = shape.value(i);
                let items = values.value(i);
                let extent = dims
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .values()
                    .iter()
                    .try_fold(1u64, |n, &d| n.checked_mul(d).filter(|&n| n > 0));
                if shape.is_null(i)
                    || values.is_null(i)
                    || dims.null_count() != 0
                    || items.null_count() != 0
                    || extent != Some(items.len() as u64)
                {
                    return Err(Error::Schema("invalid dynamic tensor shape or data".into()));
                }
            }
        }
        TypeSpec::Tensor(_) => {
            let tensor = arr.as_fixed_size_list();
            // A null tensor owns a hidden fixed-width span. Inspect only the
            // visible spans, even when the file permits null scalar elements.
            if let Some(elements) = tensor.values().nulls()
                && elements.null_count() > 0
            {
                let width = tensor.value_length() as usize;
                if tensor.nulls().is_none_or(|rows| {
                    rows.valid_slices().any(|(start, end)| {
                        elements.slice(start * width, (end - start) * width).null_count() > 0
                    })
                }) {
                    return Err(Error::Schema("null element in dense tensor".into()));
                }
            }
        }
        TypeSpec::Blob
            if arr.data_type() == &D::Binary
                && arr
                    .as_binary::<i32>()
                    .value_offsets()
                    .windows(2)
                    .enumerate()
                    .any(|(i, p)| arr.is_valid(i) && p[1] - p[0] > 65536) =>
        {
            return Err(Error::Schema("inline blob exceeds 64 KiB, use Store::blobs".into()));
        }
        _ => {}
    }
    Ok(())
}
pub fn validate_batch(schema: &tl_graph::Schema, batch: &RecordBatch) -> Result<()> {
    if schema.is_empty() || schema.len() != batch.num_columns() {
        return Err(invalid("wrong column count"));
    }
    validate_prefix(schema, batch)
}
pub fn validate_prefix(schema: &tl_graph::Schema, batch: &RecordBatch) -> Result<()> {
    for (column, (field, arr)) in schema.iter().zip(batch.columns()).enumerate() {
        if field.name != batch.schema().field(column).name().as_str() {
            return Err(invalid("wrong column order or name"));
        }
        validate_values(&field.ty, arr).map_err(|e| Error::Schema(format!("column {}: {e}", field.name)))?;
    }
    Ok(())
}
