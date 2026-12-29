//! Physical schema for leaf invocations, including declared keys and nullability.
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use std::collections::HashMap;
use std::sync::Arc;
use tl_core::{Result, invalid, runtime};
use tl_graph::TypeSpec;

pub fn worker_fields(schema: &[tl_graph::Field]) -> Result<Fields> {
    if schema.is_empty() {
        return Err(invalid("worker output requires value fields"));
    }
    let columns = schema.iter().map(|f| field(&f.name, &f.ty, f.key)).collect::<Result<Vec<_>>>()?;
    Ok(Fields::from(columns))
}

fn field(name: &str, ty: &TypeSpec, key: bool) -> Result<Field> {
    let mut metadata = HashMap::new();
    if key {
        metadata.insert("tl.key".into(), "true".into());
    }
    let (ty, nullable) = match ty {
        TypeSpec::Nullable(inner) => (&**inner, true),
        ty => (ty, false),
    };
    let dtype = match ty {
        TypeSpec::Int => DataType::Int64,
        TypeSpec::Float => DataType::Float64,
        TypeSpec::Str => DataType::Utf8,
        TypeSpec::Bool => DataType::Boolean,
        TypeSpec::Bytes => DataType::Binary,
        TypeSpec::Blob => DataType::FixedSizeBinary(52),
        TypeSpec::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
        TypeSpec::List(child) => DataType::List(Arc::new(field("item", child, false)?)),
        TypeSpec::Record(_, fields) => DataType::Struct(worker_fields(fields)?),
        TypeSpec::Tensor(dims) => {
            metadata.insert("tl.tensor".into(), serde_json::to_string(dims).map_err(runtime)?);
            tensor_type(dims)?
        }
        _ => return Err(invalid("unsupported worker output field")),
    };
    Ok(Field::new(name, dtype, nullable).with_metadata(metadata))
}

/// The canonical tensor layout of `tl_graph::tensor_layout`, with non-null
/// elements. Workers, the store and SQL must all build exactly this type.
fn tensor_type(dims: &[String]) -> Result<DataType> {
    use tl_graph::TensorLayout as L;
    let child = |ty| Arc::new(Field::new("item", ty, false));
    Ok(match tl_graph::tensor_layout(dims).ok_or_else(|| invalid("invalid worker tensor type"))? {
        L::Values => DataType::List(child(DataType::Float64)),
        L::Dynamic(dtype) => DataType::Struct(
            vec![
                Field::new("shape", DataType::List(child(DataType::UInt64)), false),
                Field::new("values", DataType::List(child(element(dtype))), false),
            ]
            .into(),
        ),
        L::Fixed(dtype, width) => DataType::FixedSizeList(child(element(dtype)), width),
    })
}

fn element(dtype: &str) -> DataType {
    match dtype {
        "bool" => DataType::Boolean,
        "f16" => DataType::Float16,
        "f32" => DataType::Float32,
        "i8" => DataType::Int8,
        "i16" => DataType::Int16,
        "i32" => DataType::Int32,
        "i64" => DataType::Int64,
        "u8" => DataType::UInt8,
        "u16" => DataType::UInt16,
        "u32" => DataType::UInt32,
        "u64" => DataType::UInt64,
        _ => DataType::Float64,
    }
}
