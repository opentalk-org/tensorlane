//! Query rows as JSON lines: `{"Columns":[…]}` once, then `{"Rows":[…]}`
//! for each batch the engine makes.
use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float32Type, Float64Type, Int64Type, UInt64Type},
};
use arrow_ipc::reader::StreamDecoder;
use arrow_json::{
    EncoderFactory, EncoderOptions, WriterBuilder,
    writer::{Encoder, JsonArray, NullableEncoder},
};
use arrow_schema::{ArrowError, DataType, FieldRef, Schema};
use hyper::body::Bytes;
use serde_json::{Value, json};
use std::{io::Write, sync::Arc};
use tl_core::{Result, runtime};

/// Arrow bytes of rows in one line, which both sides hold whole.
const LINE_BYTES: usize = 4 << 20;

/// The largest integer every JSON reader keeps exact.
const EXACT: u64 = (1 << 53) - 1;

/// Rows a node encoded for a `tl` session, read back for a JSON caller.
#[derive(Default)]
pub(super) struct Decoder {
    decoder: StreamDecoder,
    described: bool,
}

impl Decoder {
    pub(super) fn lines(&mut self, frame: Bytes) -> Result<Vec<u8>> {
        let mut lines = Vec::new();
        let mut input = frame.into();
        loop {
            let batch = self.decoder.decode(&mut input).map_err(runtime)?;
            // The schema arrives before any batch, and alone for no rows.
            if !self.described
                && let Some(schema) = self.decoder.schema()
            {
                self.described = true;
                lines.extend(columns(&schema)?);
            }
            let Some(batch) = batch else { return Ok(lines) };
            for part in parts(&batch) {
                lines.extend(rows(&part)?);
            }
        }
    }
}

/// A column's type as an SDK reads values back: a name, `{"List": type}` or
/// `{"Struct": columns}`. `File` is stored apart from the row.
fn kind(ty: &DataType) -> Value {
    match ty {
        // A tensor is a flat list of its elements.
        DataType::List(item) | DataType::FixedSizeList(item, _) => json!({"List": kind(item.data_type())}),
        DataType::Struct(fields) => {
            let field = |field: &FieldRef| json!({"name": field.name(), "type": kind(field.data_type())});
            json!({"Struct": fields.iter().map(field).collect::<Vec<_>>()})
        }
        DataType::FixedSizeBinary(52) => "File".into(),
        DataType::Binary => "Bytes".into(),
        ty => ty.to_string().into(),
    }
}

/// `kind` is the declared Tensorlane type, where there is one.
pub(super) fn columns(schema: &Schema) -> Result<Vec<u8>> {
    let columns = schema.fields().iter().map(|field| {
        let declared = field.metadata().get("tensorlane.type");
        let declared = declared.and_then(|kind| serde_json::from_str::<Value>(kind).ok());
        let ty = kind(field.data_type());
        json!({"name": field.name(), "type": ty, "nullable": field.is_nullable(), "kind": declared})
    });
    let mut line = serde_json::to_vec(&json!({"Columns": columns.collect::<Vec<_>>()})).map_err(runtime)?;
    line.push(b'\n');
    Ok(line)
}

/// The batch in slices of about `LINE_BYTES`, so large values never make one
/// line as large as a batch of them.
pub(super) fn parts(batch: &RecordBatch) -> impl Iterator<Item = RecordBatch> + '_ {
    let rows = batch.num_rows();
    let size = (rows * LINE_BYTES / batch.get_array_memory_size().max(1)).clamp(1, rows.max(1));
    (0..rows.max(1)).step_by(size).map(move |at| batch.slice(at, size.min(rows - at)))
}

pub(crate) fn rows(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut line = b"{\"Rows\":".to_vec();
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(ExactNumbers))
        .build::<_, JsonArray>(&mut line);
    writer.write(batch).map_err(runtime)?;
    writer.finish().map_err(runtime)?;
    drop(writer);
    line.extend_from_slice(b"}\n");
    Ok(line)
}

/// Numbers JSON cannot hold are written as text: integers beyond 2^53, which
/// readers would round, and NaN and the infinities, which would become null.
/// The column's type tells an SDK to read them back.
#[derive(Debug)]
struct ExactNumbers;

struct Number<F>(F);

impl<F: Fn(usize, &mut Vec<u8>)> Encoder for Number<F> {
    fn encode(&mut self, index: usize, out: &mut Vec<u8>) {
        self.0(index, out);
    }
}

fn integer(negative: bool, size: u64, out: &mut Vec<u8>) {
    let sign = if negative { "-" } else { "" };
    let quote = if size > EXACT { "\"" } else { "" };
    write!(out, "{quote}{sign}{size}{quote}").expect("writing to memory");
}

fn float(value: impl serde::Serialize + Into<f64> + Copy, out: &mut Vec<u8>) {
    let wide: f64 = value.into();
    if wide.is_finite() {
        serde_json::to_writer(out, &value).expect("a finite number is JSON");
    } else if wide.is_nan() {
        out.extend_from_slice(b"\"NaN\"");
    } else {
        out.extend_from_slice(if wide > 0.0 { b"\"Infinity\"" } else { b"\"-Infinity\"" });
    }
}

impl EncoderFactory for ExactNumbers {
    fn make_default_encoder<'a>(
        &self,
        _field: &'a FieldRef,
        array: &'a dyn Array,
        _options: &'a EncoderOptions,
    ) -> std::result::Result<Option<NullableEncoder<'a>>, ArrowError> {
        let encoder: Box<dyn Encoder + 'a> = match array.data_type() {
            DataType::Int64 => {
                let values = array.as_primitive::<Int64Type>().values();
                Box::new(Number(move |i: usize, out: &mut Vec<u8>| {
                    integer(values[i] < 0, values[i].unsigned_abs(), out)
                }))
            }
            DataType::UInt64 => {
                let values = array.as_primitive::<UInt64Type>().values();
                Box::new(Number(move |i: usize, out: &mut Vec<u8>| integer(false, values[i], out)))
            }
            DataType::Float64 => {
                let values = array.as_primitive::<Float64Type>().values();
                Box::new(Number(move |i: usize, out: &mut Vec<u8>| float(values[i], out)))
            }
            DataType::Float32 => {
                let values = array.as_primitive::<Float32Type>().values();
                Box::new(Number(move |i: usize, out: &mut Vec<u8>| float(values[i], out)))
            }
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(encoder, array.nulls().cloned())))
    }
}

#[test]
fn large_values_leave_in_small_lines() {
    let batch = |rows: usize, size: usize| {
        let values = arrow_array::BinaryArray::from_iter_values((0..rows).map(|_| vec![7; size]));
        RecordBatch::try_from_iter([("data", Arc::new(values) as arrow_array::ArrayRef)]).unwrap()
    };
    let sizes = |batch: &RecordBatch| parts(batch).map(|part| part.num_rows()).collect::<Vec<_>>();
    let large = sizes(&batch(64, 256 << 10));
    assert!(large.len() >= 4 && large.iter().sum::<usize>() == 64, "{large:?}");
    assert_eq!(sizes(&batch(3, LINE_BYTES)), [1, 1, 1]);
    assert_eq!(sizes(&batch(1000, 1)), [1000]);
    assert_eq!(sizes(&batch(0, 1)), [0]);
}

#[test]
fn tensor_columns_name_their_elements() {
    let element = std::sync::Arc::new(arrow_schema::Field::new("item", DataType::Int64, false));
    assert_eq!(kind(&DataType::FixedSizeList(element, 4)), json!({"List": "Int64"}));
}
