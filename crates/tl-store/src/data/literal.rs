//! Convert a bounded page of checked, JSON-encoded cells in projection order.
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int64Array, ListArray, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{Field, Schema as ArrowSchema};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::sync::Arc;
use tl_core::{Result, invalid, runtime};
use tl_graph::{Schema, TypeSpec};

fn optional<'a, T>(v: &'a Value, get: impl FnOnce(&'a Value) -> Option<T>) -> Result<Option<T>> {
    if v.is_null() {
        return Ok(None);
    }
    get(v).map(Some).ok_or_else(|| invalid("invalid inline value"))
}

fn field(name: &str, ty: &TypeSpec, array: &ArrayRef) -> Field {
    Field::new(name, array.data_type().clone(), matches!(ty, TypeSpec::Nullable(_)))
}

fn column(ty: &TypeSpec, values: Vec<Value>) -> Result<ArrayRef> {
    let ty = match ty {
        TypeSpec::Nullable(t) => t.as_ref(),
        _ if values.iter().any(Value::is_null) => return Err(invalid("unexpected null in inline input")),
        _ => ty,
    };
    macro_rules! typed {
        ($array:ty,$get:expr) => {
            values.iter().map(|v| optional(v, $get)).collect::<Result<$array>>()?
        };
    }
    Ok(match ty {
        TypeSpec::Int => Arc::new(typed!(Int64Array, Value::as_i64)),
        TypeSpec::Float => Arc::new(typed!(Float64Array, Value::as_f64)),
        TypeSpec::Bool => Arc::new(typed!(BooleanArray, Value::as_bool)),
        TypeSpec::Str => Arc::new(typed!(StringArray, Value::as_str)),
        TypeSpec::Bytes => Arc::new(typed!(BinaryArray, |v| STANDARD.decode(v.as_str()?).ok())),
        TypeSpec::Timestamp => {
            let array = typed!(TimestampMicrosecondArray, |v| {
                chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok().map(|t| t.timestamp_micros())
            });
            Arc::new(array)
        }
        TypeSpec::List(item) => {
            let nulls = NullBuffer::from_iter(values.iter().map(|v| !v.is_null()));
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut children = Vec::new();
            offsets.push(0);
            for v in values {
                match v {
                    Value::Array(items) => children.extend(items),
                    Value::Null => (),
                    _ => return Err(invalid("expected a list cell")),
                }
                offsets.push(i32::try_from(children.len()).map_err(runtime)?);
            }
            let child = column(item, children)?;
            Arc::new(
                ListArray::try_new(
                    Arc::new(field("item", item, &child)),
                    OffsetBuffer::new(offsets.into()),
                    child,
                    Some(nulls),
                )
                .map_err(runtime)?,
            )
        }
        _ => return Err(invalid("unsupported inline data type")),
    })
}

pub(super) fn pages<'a>(
    schema: &'a Schema,
    rows: &'a [Vec<String>],
) -> impl Iterator<Item = Result<RecordBatch>> + 'a {
    rows.chunks(1024).map(|page| decode(schema, page))
}

pub(super) fn decode(schema: &Schema, rows: &[Vec<String>]) -> Result<RecordBatch> {
    if rows.iter().any(|row| row.len() != schema.len()) {
        return Err(invalid("inline row width does not match schema"));
    }
    let mut fields = Vec::with_capacity(schema.len());
    let mut columns = Vec::with_capacity(schema.len());
    for (i, declared) in schema.iter().enumerate() {
        let values =
            rows.iter().map(|row| serde_json::from_str(&row[i]).map_err(runtime)).collect::<Result<_>>()?;
        let array = column(&declared.ty, values)?;
        let mut f = field(&declared.name, &declared.ty, &array);
        if declared.key {
            f = f.with_metadata([("tl.key".into(), "true".into())].into());
        }
        fields.push(f);
        columns.push(array);
    }
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(runtime)
}

#[cfg(test)]
mod tests {
    use super::pages;
    use arrow_array::{Array, Int64Array, ListArray, RecordBatch, StringArray};
    use arrow_schema::DataType;
    use tl_core::Result;
    use tl_graph::{Field, TypeSpec};

    #[test]
    fn inline_checked_json_cells_and_bounded_pages() -> Result<()> {
        let schema = vec![
            Field::new("x", TypeSpec::Int),
            Field::new("name", TypeSpec::Nullable(Box::new(TypeSpec::Str))),
            Field::new("xs", TypeSpec::List(Box::new(TypeSpec::Int))),
            Field::new("flag", TypeSpec::Bool),
            Field::new("binary", TypeSpec::Bytes),
            Field::new("time", TypeSpec::Timestamp),
            Field::new("real", TypeSpec::Float),
        ];
        let row =
            vec!["-5", r#""a\"b""#, "[9,17]", "true", r#""AQI=""#, r#""1970-01-01T00:00:00.001Z""#, "-0.0"]
                .into_iter()
                .map(String::from)
                .collect::<Vec<_>>();
        let mut rows = vec![row.clone(); 1025];
        rows[0][1] = "null".into();
        let sink = pages(&schema, &rows).collect::<Result<Vec<_>>>()?;
        assert_eq!(sink.iter().map(RecordBatch::num_rows).sum::<usize>(), 1025);
        assert_eq!(sink.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [1024, 1]);
        let b = &sink[0];
        assert_eq!(b.column(0).data_type(), &DataType::Int64);
        assert_eq!(b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), -5);
        assert!(b.column(1).is_null(0));
        assert_eq!(b.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(1), "a\"b");
        let list = b.column(2).as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value(0).as_ref(), &Int64Array::from(vec![9, 17]));
        assert!(b.column(3).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap().value(0));
        assert_eq!(b.column(4).as_any().downcast_ref::<arrow_array::BinaryArray>().unwrap().value(0), [1, 2]);
        assert_eq!(
            b.column(5).as_any().downcast_ref::<arrow_array::TimestampMicrosecondArray>().unwrap().value(0),
            1000
        );
        assert!(
            b.column(6)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap()
                .value(0)
                .is_sign_negative()
        );
        assert_eq!(pages(&schema, &[]).count(), 0);
        let mut invalid = row.clone();
        invalid[0] = "false".into();
        for row in [invalid, vec![]] {
            assert!(pages(&schema, &[row]).next().unwrap().is_err());
        }
        Ok(())
    }
}
