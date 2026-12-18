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
        TypeSpec::Tensor(dims) => {
            metadata.insert("tl.tensor".into(), serde_json::to_string(dims).map_err(runtime)?);
            let item = match dims.first().map(String::as_str) {
                Some("f32") => DataType::Float32,
                Some("f64") | None => DataType::Float64,
                Some("i8") => DataType::Int8,
                Some("i16") => DataType::Int16,
                Some("i32") => DataType::Int32,
                Some("i64") => DataType::Int64,
                Some("u8") => DataType::UInt8,
                _ => return Err(invalid("invalid worker tensor type")),
            };
            let item = Arc::new(Field::new("item", item, false));
            if dims.is_empty() {
                DataType::List(item)
            } else {
                let width = dims[1..]
                    .iter()
                    .try_fold(1i32, |w, n| w.checked_mul(n.parse::<i32>().ok()?))
                    .filter(|w| *w > 0)
                    .ok_or_else(|| invalid("invalid tensor width"))?;
                DataType::FixedSizeList(item, width)
            }
        }
        _ => return Err(invalid("unsupported worker output field")),
    };
    Ok(Field::new(name, dtype, nullable).with_metadata(metadata))
}
