//! Bidirectional type conversion between `.tlane` type strings and Arrow schemas.

use crate::check::TableSchema;
use crate::pyast::PyField;
use arrow_schema::{DataType, Field, Fields, Schema};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

pub(crate) fn table_to_arrow_schema(ts: &TableSchema, records: &BTreeMap<String, Vec<PyField>>) -> Schema {
    let mut fields = Vec::with_capacity(ts.columns.len());
    for (col, ty) in &ts.columns {
        let (dt, nullable) = tlane_to_arrow(ty, records, 0);
        fields.push(Field::new(col, dt, nullable));
    }
    if fields.is_empty() {
        fields.push(Field::new("_id", DataType::Utf8, false));
    }
    Schema::new(fields)
}

pub(crate) fn tlane_to_arrow(
    ty: &str,
    records: &BTreeMap<String, Vec<PyField>>,
    depth: usize,
) -> (DataType, bool) {
    let raw = ty.trim().trim_matches('"').trim_matches('\'');
    let (inner, nullable) = strip_optional(raw);
    if depth > 4 {
        return (DataType::Utf8, true);
    }
    match inner {
        "str" | "json" => (DataType::Utf8, nullable),
        "int" => (DataType::Int64, nullable),
        "float" => (DataType::Float64, nullable),
        "bool" => (DataType::Boolean, nullable),
        "bytes" | "blob" | "Path" | "pathlib.Path" => (DataType::Binary, nullable),
        "timestamp" => (DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None), nullable),
        "date" => (DataType::Date32, nullable),
        _ => {
            if let Some(elem) = strip_generic_ci(inner, "list") {
                let (edt, enull) = tlane_to_arrow(elem, records, depth + 1);
                return (DataType::List(Arc::new(Field::new("item", edt, enull))), nullable);
            }
            if let Some(kv) = strip_generic_ci(inner, "dict")
                && let [k, v] = crate::dag::split_top(kv, ',').as_slice()
            {
                let (kdt, _) = tlane_to_arrow(k, records, depth + 1);
                let (vdt, vnull) = tlane_to_arrow(v, records, depth + 1);
                let entries = Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("keys", kdt, false),
                        Field::new("values", vdt, vnull),
                    ])),
                    false,
                );
                return (DataType::Map(Arc::new(entries), false), nullable);
            }
            if let Some(fs) = records.get(inner)
                && !fs.is_empty()
            {
                let sub: Vec<Field> = fs
                    .iter()
                    .map(|f| {
                        let (fdt, fnull) = tlane_to_arrow(&f.annotation, records, depth + 1);
                        Field::new(&f.name, fdt, fnull)
                    })
                    .collect();
                return (DataType::Struct(Fields::from(sub)), nullable);
            }
            (DataType::Utf8, true)
        }
    }
}

fn strip_generic_ci<'a>(ty: &'a str, name: &str) -> Option<&'a str> {
    let rest = ty.strip_suffix(']')?;
    let (head, inner) = rest.split_once('[')?;
    head.trim().eq_ignore_ascii_case(name).then_some(inner)
}

pub(crate) fn strip_optional(ty: &str) -> (&str, bool) {
    let t = ty.trim();
    if let Some(inner) = t.strip_prefix("NotRequired[").and_then(|s| s.strip_suffix(']')) {
        return (strip_optional(inner).0, true);
    }
    if let Some(inner) = t.strip_suffix('?') {
        return (inner.trim(), true);
    }
    if let Some(inner) = t.strip_prefix("Optional[").and_then(|s| s.strip_suffix(']')) {
        return (inner.trim(), true);
    }
    if t.contains('|') {
        let parts: Vec<&str> = t.split('|').map(str::trim).collect();
        let has_none = parts.contains(&"None");
        let non_none: Vec<&str> = parts.into_iter().filter(|p| *p != "None").collect();
        if has_none && non_none.len() == 1 {
            return (non_none[0], true);
        }
    }
    (t, false)
}

pub(crate) fn arrow_to_tlane(
    dt: &DataType,
    nullable: bool,
    struct_names: &HashMap<Vec<String>, String>,
) -> String {
    let base = match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "str".into(),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => "int".into(),
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => "float".into(),
        DataType::Boolean => "bool".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "bytes".into(),
        DataType::Timestamp(_, _) => "timestamp".into(),
        DataType::Date32 | DataType::Date64 => "date".into(),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("list[{}]", arrow_to_tlane(f.data_type(), f.is_nullable(), struct_names))
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(fs) = entries.data_type()
                && fs.len() == 2
            {
                let kt = arrow_to_tlane(fs[0].data_type(), false, struct_names);
                let vt = arrow_to_tlane(fs[1].data_type(), fs[1].is_nullable(), struct_names);
                format!("dict[{kt}, {vt}]")
            } else {
                "dict".into()
            }
        }
        DataType::Struct(fs) => {
            let mut keys: Vec<String> = fs.iter().map(|f| f.name().clone()).collect();
            keys.sort();
            struct_names.get(&keys).cloned().unwrap_or_else(|| "struct".into())
        }
        DataType::Null => "None".into(),
        _ => "str".into(),
    };
    if nullable && base != "None" && !base.ends_with('?') { format!("{base}?") } else { base }
}
