//! Strict typed NDJSON. Decode directly into column buffers. Reading a JSON
//! map into a Value would lose duplicate keys before validation.
use arrow_array::{
    RecordBatch,
    builder::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, ListBuilder,
        StringBuilder, TimestampMicrosecondBuilder, make_builder,
    },
};
use arrow_schema::{DataType as D, Field, Schema, SchemaRef, TimeUnit};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::{collections::HashMap, fmt, sync::Arc};
use tl_core::{invalid, runtime};

type Builder = Box<dyn ArrayBuilder>;
type List = ListBuilder<Builder>;

// SQL exposes authenticated blob references. An SDK can supply only inline
// bytes, never a descriptor granting access to another stored object.
pub(super) fn inline(schema: SchemaRef) -> SchemaRef {
    fn field(f: &Arc<Field>) -> Arc<Field> {
        let data = match f.data_type() {
            D::FixedSizeBinary(52) => D::Binary,
            D::List(item) => D::List(field(item)),
            _ => return f.clone(),
        };
        Arc::new(f.as_ref().clone().with_data_type(data))
    }
    Arc::new(Schema::new(schema.fields().iter().map(field).collect::<Vec<_>>()))
}

pub(super) fn batch(schema: SchemaRef, bytes: &[u8]) -> tl_core::Result<RecordBatch> {
    let mut columns = Vec::new();
    let mut indices = HashMap::new();
    for (index, field) in schema.fields().iter().enumerate() {
        indices.insert(field.name().as_str(), index);
        columns.push(make_builder(field.data_type(), 0));
    }
    let body = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    for (index, line) in body.split(|&b| b == b'\n').enumerate() {
        let mut input = serde_json::Deserializer::from_slice(line);
        let row = Row { schema: &schema, indices: &indices, columns: &mut columns, index };
        // Do not reflect raw values or field names back to clients.
        input.deserialize_map(row).and_then(|_| input.end()).map_err(|error| {
            invalid(format!("malformed edit row {} at byte {}", index + 1, error.column()))
        })?;
    }
    let arrays = columns.iter_mut().map(|builder| builder.finish()).collect();
    RecordBatch::try_new(schema, arrays).map_err(runtime)
}

struct Row<'a> {
    schema: &'a Schema,
    indices: &'a HashMap<&'a str, usize>,
    columns: &'a mut [Builder],
    index: usize,
}

impl<'de> Visitor<'de> for Row<'_> {
    type Value = ();

    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("an edit record")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut count = 0;
        while let Some(index) = map.next_key_seed(Key(self.indices))? {
            let builder = self.columns[index].as_mut();
            if builder.len() != self.index {
                return Err(A::Error::custom("duplicate edit field"));
            }
            map.next_value_seed(Cell(self.schema.field(index), builder))?;
            count += 1;
        }
        if count != self.columns.len() {
            return Err(A::Error::custom("missing edit field"));
        }
        Ok(())
    }
}

struct Key<'a>(&'a HashMap<&'a str, usize>);

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = usize;
    fn deserialize<A: Deserializer<'de>>(self, input: A) -> Result<usize, A::Error> {
        input.deserialize_str(self)
    }
}

impl Visitor<'_> for Key<'_> {
    type Value = usize;
    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("a declared column name")
    }

    fn visit_str<E: Error>(self, name: &str) -> Result<usize, E> {
        self.0.get(name).copied().ok_or_else(|| E::custom("unknown edit field"))
    }
}

struct Cell<'a>(&'a Field, &'a mut dyn ArrayBuilder);

impl<'a> Cell<'a> {
    fn builder<B: ArrayBuilder, E: Error>(self) -> Result<&'a mut B, E> {
        self.1.as_any_mut().downcast_mut().ok_or_else(|| E::custom("wrong edit field type"))
    }
}

impl<'de> DeserializeSeed<'de> for Cell<'_> {
    type Value = ();
    fn deserialize<A: Deserializer<'de>>(self, input: A) -> Result<(), A::Error> {
        input.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Cell<'_> {
    type Value = ();
    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        write!(out, "{}", self.0.data_type())
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        if !self.0.is_nullable() {
            return Err(E::custom("null in required edit column"));
        }
        match self.0.data_type() {
            D::Int64 => self.builder::<Int64Builder, E>()?.append_null(),
            D::Float64 => self.builder::<Float64Builder, E>()?.append_null(),
            D::Boolean => self.builder::<BooleanBuilder, E>()?.append_null(),
            D::Utf8 => self.builder::<StringBuilder, E>()?.append_null(),
            D::Binary => self.builder::<BinaryBuilder, E>()?.append_null(),
            D::Timestamp(TimeUnit::Microsecond, _) => {
                self.builder::<TimestampMicrosecondBuilder, E>()?.append_null()
            }
            D::List(_) => self.builder::<List, E>()?.append(false),
            _ => return Err(E::custom("unsupported edit column")),
        }
        Ok(())
    }

    fn visit_bool<E: Error>(self, value: bool) -> Result<(), E> {
        self.builder::<BooleanBuilder, E>()?.append_value(value);
        Ok(())
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<(), E> {
        if self.0.data_type() == &D::Float64 {
            self.visit_f64(value as f64)
        } else {
            self.builder::<Int64Builder, E>()?.append_value(value);
            Ok(())
        }
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<(), E> {
        self.visit_i64(i64::try_from(value).map_err(|_| E::custom("integer overflow"))?)
    }

    fn visit_f64<E: Error>(self, value: f64) -> Result<(), E> {
        self.builder::<Float64Builder, E>()?.append_value(value);
        Ok(())
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<(), E> {
        match self.0.data_type() {
            D::Utf8 => self.builder::<StringBuilder, E>()?.append_value(value),
            D::Binary => {
                let bytes = STANDARD.decode(value).map_err(|_| E::custom("invalid base64 bytes"))?;
                self.builder::<BinaryBuilder, E>()?.append_value(bytes);
            }
            D::Timestamp(TimeUnit::Microsecond, _) => {
                let time = chrono::DateTime::parse_from_rfc3339(value)
                    .map(|dt| dt.to_utc())
                    .or_else(|_| value.parse::<chrono::NaiveDateTime>().map(|dt| dt.and_utc()))
                    .map_err(|_| E::custom("invalid ISO timestamp"))?;
                if !time.timestamp_subsec_nanos().is_multiple_of(1000) {
                    return Err(E::custom("timestamp exceeds microsecond precision"));
                }
                self.builder::<TimestampMicrosecondBuilder, E>()?.append_value(time.timestamp_micros());
            }
            _ => return Err(E::custom("unexpected edit string")),
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<(), A::Error> {
        let D::List(item) = self.0.data_type() else {
            return Err(A::Error::custom("unexpected edit list"));
        };
        let list = self.builder::<List, A::Error>()?;
        while input.next_element_seed(Cell(item, list.values().as_mut()))?.is_some() {}
        list.append(true);
        Ok(())
    }
}
