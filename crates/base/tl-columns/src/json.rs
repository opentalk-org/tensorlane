//! Strict typed NDJSON. Decode directly into column buffers. Reading a JSON
//! map into a Value would lose duplicate keys before validation.
use arrow_array::{
    RecordBatch,
    builder::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, FixedSizeListBuilder, Float16Builder, Float32Builder,
        Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
        StructBuilder, TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder,
        UInt64Builder, make_builder,
    },
};
use arrow_schema::{DataType as D, Field, Schema, SchemaRef, TimeUnit};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
use std::{collections::HashMap, fmt, sync::Arc};
use tl_core::{invalid, runtime};

mod file;
mod number;
mod shape;
mod tensor;
pub use file::StoredFile;
use shape::{Record, Shape};
use tensor::Tensor;
#[cfg(test)]
mod tests;

/// Decoding budgets are counted in MiB.
const MIB: usize = 1024 * 1024;
type Builder = Box<dyn ArrayBuilder>;
type List = ListBuilder<Builder>;

// SQL exposes authenticated blob references. An SDK can supply only inline
// bytes, never a descriptor granting access to another stored object.
pub fn inline_schema(schema: SchemaRef) -> SchemaRef {
    fn field(f: &Arc<Field>) -> Arc<Field> {
        let data = match f.data_type() {
            D::FixedSizeBinary(52) => D::Binary,
            D::List(item) => D::List(field(item)),
            D::Struct(fields) => D::Struct(fields.iter().map(field).collect()),
            _ => return f.clone(),
        };
        Arc::new(f.as_ref().clone().with_data_type(data))
    }
    Arc::new(Schema::new(schema.fields().iter().map(field).collect::<Vec<_>>()))
}

/// Edit uploads always supply every field, including nullable columns.
/// Returns the stored files the rows name, whose cells are empty.
pub fn decode_json_batch(schema: SchemaRef, bytes: &[u8]) -> tl_core::Result<(RecordBatch, Vec<StoredFile>)> {
    decode(schema, bytes, None)
}

/// Decode a page of records. Missing nullable fields denote null. Use the
/// supplied row offset to report errors without revealing raw payloads.
pub fn decode_json_records(schema: SchemaRef, bytes: &[u8], offset: u64) -> tl_core::Result<RecordBatch> {
    Ok(decode(schema, bytes, Some(offset))?.0)
}

// Inline rows are already arranged in projection order. Use the same
// typed cell decoder as files and edits without rebuilding JSON objects.
pub(crate) fn cells(schema: SchemaRef, rows: &[Vec<String>]) -> tl_core::Result<RecordBatch> {
    let budget = std::cell::Cell::new(64 * MIB);
    let record = Record::new(schema.fields(), &budget)?;
    let mut columns = Vec::with_capacity(schema.fields.len());
    for (i, field) in schema.fields().iter().enumerate() {
        // A declared tensor width can dwarf a literal containing only nulls.
        // Let the same per-cell budget as file and edit uploads charge padding.
        let capacity = if record.shapes[i].is_some() { 0 } else { rows.len() };
        let mut builder = make_builder(field.data_type(), capacity);
        for row in rows {
            let mut input = serde_json::Deserializer::from_str(&row[i]);
            Cell(field, builder.as_mut(), record.shapes[i].as_deref(), false)
                .deserialize(&mut input)
                .and_then(|_| input.end())
                .map_err(|_| invalid("invalid inline value"))?;
        }
        columns.push(builder.finish());
    }
    RecordBatch::try_new(schema, columns).map_err(runtime)
}

fn decode(
    schema: SchemaRef,
    bytes: &[u8],
    offset: Option<u64>,
) -> tl_core::Result<(RecordBatch, Vec<StoredFile>)> {
    // A compact list of nulls can require large fixed-width buffers. Count
    // implicit record slots and hidden tensor elements against one allowance.
    let padding_left = std::cell::Cell::new(64 * MIB);
    let mut record = Record::new(schema.fields(), &padding_left)?;
    if offset.is_none() {
        record.accept_files();
    }
    let mut columns: Vec<_> = schema.fields().iter().map(|f| make_builder(f.data_type(), 0)).collect();
    let body = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    for (index, line) in body.split(|&b| b == b'\n').enumerate() {
        let mut input = serde_json::Deserializer::from_slice(line);
        let row = if offset.is_some()
            && columns.len() == 1
            && schema.field(0).name() == "value"
            && line.iter().find(|c| !c.is_ascii_whitespace()) != Some(&b'{')
        {
            Cell(schema.field(0), columns[0].as_mut(), record.shapes[0].as_deref(), false)
                .deserialize(&mut input)
        } else {
            input.deserialize_map(Row {
                record: &record,
                columns: &mut columns,
                index,
                nullable: offset.is_some(),
                text: offset.is_none(),
            })
        };
        // Do not reflect raw values or field names back to clients.
        row.and_then(|_| input.end()).map_err(|error| {
            let kind = if offset.is_some() { "JSON" } else { "edit" };
            invalid(format!(
                "malformed {kind} row {} at byte {}",
                offset.unwrap_or_default() + index as u64 + 1,
                error.column()
            ))
        })?;
    }
    let arrays = columns.iter_mut().map(|builder| builder.finish()).collect();
    let files = record.files();
    Ok((RecordBatch::try_new(schema, arrays).map_err(runtime)?, files))
}

struct Row<'a> {
    record: &'a Record<'a>,
    columns: &'a mut [Builder],
    index: usize,
    nullable: bool,
    text: bool,
}

impl<'de> Visitor<'de> for Row<'_> {
    type Value = ();

    fn expecting(&self, out: &mut fmt::Formatter) -> fmt::Result {
        out.write_str("an edit record")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut count = 0;
        while let Some(index) = map.next_key_seed(Key(&self.record.indices))? {
            let builder = self.columns[index].as_mut();
            if builder.len() != self.index {
                return Err(A::Error::custom("duplicate edit field"));
            }
            map.next_value_seed(Cell(
                &self.record.fields[index],
                builder,
                self.record.shapes[index].as_deref(),
                self.text,
            ))?;
            count += 1;
        }
        if count != self.columns.len() {
            if !self.nullable {
                return Err(A::Error::custom("missing edit field"));
            }
            for (i, column) in self.columns.iter_mut().enumerate() {
                if column.len() == self.index {
                    self.record.hidden::<A::Error>(i)?;
                    Cell(&self.record.fields[i], column.as_mut(), self.record.shapes[i].as_deref(), false)
                        .visit_unit()?;
                }
            }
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

/// The last field accepts large numbers as text (`number`): edits only,
/// because a file that quotes a number has the wrong type.
struct Cell<'a>(&'a Field, &'a mut dyn ArrayBuilder, Option<&'a Shape<'a>>, bool);

impl<'a> Cell<'a> {
    fn pad<E: Error>(self) -> Result<(), E> {
        match self.0.data_type() {
            D::Int64 => self.builder::<Int64Builder, E>()?.append_null(),
            D::Float64 => self.builder::<Float64Builder, E>()?.append_null(),
            D::Boolean => self.builder::<BooleanBuilder, E>()?.append_null(),
            D::Utf8 => self.builder::<StringBuilder, E>()?.append_null(),
            D::Binary => self.builder::<BinaryBuilder, E>()?.append_null(),
            D::Timestamp(TimeUnit::Microsecond, _) => {
                self.builder::<TimestampMicrosecondBuilder, E>()?.append_null()
            }
            D::Struct(_) => {
                let Some(Shape::Record(record)) = self.2 else {
                    return Err(E::custom("expected a record"));
                };
                let builder = self.builder::<StructBuilder, E>()?;
                // Arrow retains a slot under the absent parent for every child,
                // including a child required in all visible records.
                for (i, child) in builder.field_builders_mut().iter_mut().enumerate() {
                    record.hidden::<E>(i)?;
                    Cell(&record.fields[i], child.as_mut(), record.shapes[i].as_deref(), false).pad()?;
                }
                builder.append(false);
            }
            D::List(_) => self.builder::<List, E>()?.append(false),
            D::FixedSizeList(item, width) => {
                let Some(Shape::Tensor { padding_left, .. }) = self.2 else {
                    return Err(E::custom("missing tensor declaration"));
                };
                let count = *width as usize;
                let bytes = match item.data_type().primitive_width() {
                    Some(size) => count.saturating_mul(size),
                    None => count.div_ceil(8),
                };
                shape::reserve::<E>(padding_left, bytes)?;
                let list = self.builder::<FixedSizeListBuilder<Builder>, E>()?;
                // Arrow retains a fixed-width value slice under a null parent.
                for _ in 0..*width {
                    let cell = Cell(item, list.values().as_mut(), None, false);
                    if item.data_type() == &D::Boolean {
                        cell.visit_bool(false)?;
                    } else {
                        cell.visit_i64(0)?;
                    }
                }
                list.append(false);
            }
            _ => return Err(E::custom("unsupported edit column")),
        }
        Ok(())
    }

    /// NaN or an infinity, which only text can state.
    fn special<E: Error>(self, value: f64) -> Result<(), E> {
        if self.0.data_type() == &D::Float32 {
            self.builder::<Float32Builder, E>()?.append_value(value as f32);
            return Ok(());
        }
        self.visit_f64(value)
    }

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
        self.pad()
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<(), A::Error> {
        if let Some(Shape::File(found)) = self.2 {
            let cells = self.builder::<BinaryBuilder, A::Error>()?;
            file::read(map, cells.len(), found)?;
            cells.append_value([]);
            return Ok(());
        }
        let Some(Shape::Record(record)) = self.2 else {
            return Err(A::Error::custom("unexpected edit record"));
        };
        let text = self.3;
        let builder = self.builder::<StructBuilder, A::Error>()?;
        let index = builder.len();
        Row { record, columns: builder.field_builders_mut(), index, nullable: true, text }.visit_map(map)?;
        builder.append(true);
        Ok(())
    }

    fn visit_bool<E: Error>(self, value: bool) -> Result<(), E> {
        self.builder::<BooleanBuilder, E>()?.append_value(value);
        Ok(())
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<(), E> {
        macro_rules! integer {
            ($builder:ty) => {
                self.builder::<$builder, E>()?
                    .append_value(value.try_into().map_err(|_| E::custom("integer overflow"))?)
            };
        }
        match self.0.data_type() {
            D::Int8 => integer!(Int8Builder),
            D::Int16 => integer!(Int16Builder),
            D::Int32 => integer!(Int32Builder),
            D::Int64 => self.builder::<Int64Builder, E>()?.append_value(value),
            D::UInt8 => integer!(UInt8Builder),
            D::UInt16 => integer!(UInt16Builder),
            D::UInt32 => integer!(UInt32Builder),
            D::UInt64 => integer!(UInt64Builder),
            D::Float16 | D::Float32 | D::Float64 => return self.visit_f64(value as f64),
            _ => return Err(E::custom("expected a numeric column")),
        }
        Ok(())
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<(), E> {
        if self.0.data_type() == &D::UInt64 {
            self.builder::<UInt64Builder, E>()?.append_value(value);
            return Ok(());
        }
        self.visit_i64(i64::try_from(value).map_err(|_| E::custom("integer overflow"))?)
    }

    fn visit_f64<E: Error>(self, value: f64) -> Result<(), E> {
        type Half = <arrow_array::types::Float16Type as arrow_array::types::ArrowPrimitiveType>::Native;
        match self.0.data_type() {
            D::Float16 if Half::from_f64(value).is_finite() => {
                self.builder::<Float16Builder, E>()?.append_value(Half::from_f64(value))
            }
            D::Float32 if (value as f32).is_finite() => {
                self.builder::<Float32Builder, E>()?.append_value(value as f32)
            }
            D::Float64 => self.builder::<Float64Builder, E>()?.append_value(value),
            _ => return Err(E::custom("unexpected floating-point value")),
        }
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
            _ if self.3 => return number::text(self, value),
            _ => return Err(E::custom("unexpected edit string")),
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<(), A::Error> {
        let (shape, text) = (self.2, self.3);
        if let D::FixedSizeList(..) = self.0.data_type() {
            let Some(Shape::Tensor { element, axes, .. }) = shape else {
                return Err(A::Error::custom("missing tensor declaration"));
            };
            let list = self.builder::<FixedSizeListBuilder<Builder>, A::Error>()?;
            Tensor(element, list.values().as_mut(), axes, text).visit_seq(input)?;
            list.append(true);
            return Ok(());
        }
        let D::List(item) = self.0.data_type() else {
            return Err(A::Error::custom("unexpected edit list"));
        };
        let list = self.builder::<List, A::Error>()?;
        while input.next_element_seed(Cell(item, list.values().as_mut(), shape, text))?.is_some() {}
        list.append(true);
        Ok(())
    }
}
