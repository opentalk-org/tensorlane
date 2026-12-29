//! Rows as JSON lines, `{"Columns":[…]}` once and then `{"Rows":[…]}`, or as an Arrow IPC stream.
use std::io::Write;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int64Type, UInt64Type};
use arrow_array::{Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_json::writer::{Encoder, JsonArray, NullableEncoder};
use arrow_json::{EncoderFactory, EncoderOptions, WriterBuilder};
use arrow_schema::{ArrowError, DataType, FieldRef, Schema};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json as value};
use tl_core::{Result, invalid, runtime};
use tl_engine::BatchStream;

use super::answer::{Lines, line};

/// About how much one line or message holds, which both sides have in memory whole. Only a single row may take
/// more.
const PART_BYTES: usize = 4 << 20;
/// The largest integer that every JSON reader keeps exact.
const EXACT: u64 = (1 << 53) - 1;

/// Fail once there are more rows than a token may read with one query.
pub(super) fn limited(batches: BatchStream, limit: Option<u64>) -> BatchStream {
    let Some(limit) = limit else { return batches };
    let mut seen = 0_u64;
    Box::pin(batches.map(move |batch| {
        let batch = batch?;
        seen = seen.saturating_add(batch.num_rows() as u64);
        if seen > limit {
            return Err(invalid(format!("this token reads up to {limit} rows with one query. Add a LIMIT")));
        }
        Ok(batch)
    }))
}

/// Fail before more bytes leave than a token may read with one query. The first part describes the columns,
/// and is free.
pub(super) fn bounded(parts: Lines, limit: Option<u64>) -> Lines {
    let Some(limit) = limit else { return parts };
    let mut sent = None::<u64>;
    let check = move |part: Result<Bytes>| {
        let part = part?;
        let total = sent.map_or(0, |sent| sent.saturating_add(part.len() as u64));
        sent = Some(total);
        if total > limit {
            return Err(invalid(format!("this token reads up to {limit} bytes with one query. Add a LIMIT")));
        }
        Ok(part)
    };
    parts.map(check).boxed()
}

pub(super) fn json(batches: BatchStream) -> Lines {
    let mut described = false;
    let lines = batches.map(move |batch| {
        let batch = batch?;
        let first = !std::mem::replace(&mut described, true);
        let first = first.then(|| columns(batch.schema_ref()).map(Bytes::from));
        // One line at a time, so that a batch of large values never exists twice.
        Ok::<_, tl_core::Error>(stream::iter(first).chain(stream::iter(lines(batch))))
    });
    lines.try_flatten().boxed()
}

pub(super) fn arrow(batches: BatchStream) -> Lines {
    type Parts = stream::BoxStream<'static, Result<RecordBatch>>;
    enum State {
        First(BatchStream),
        Rest(Parts, Box<StreamWriter<Vec<u8>>>),
        End,
    }
    let step = |state| async move {
        let (mut parts, mut writer) = match state {
            State::First(mut batches) => {
                let first = batches.try_next().await?;
                let first = first.ok_or_else(|| runtime("the query has no columns"))?;
                let mut writer = StreamWriter::try_new(Vec::new(), first.schema_ref()).map_err(runtime)?;
                let head = std::mem::take(writer.get_mut());
                let all = stream::iter([Ok(first)]).chain(batches);
                let parts = all.map_ok(|batch| stream::iter(parts(batch).map(Ok))).try_flatten().boxed();
                return Ok(Some((Bytes::from(head), State::Rest(parts, writer.into()))));
            }
            State::Rest(parts, writer) => (parts, writer),
            State::End => return Ok(None),
        };
        let next = parts.try_next().await?;
        match &next {
            Some(part) => writer.write(part).map_err(runtime)?,
            None => writer.finish().map_err(runtime)?,
        }
        let bytes = Bytes::from(std::mem::take(writer.get_mut()));
        Ok(Some((bytes, if next.is_some() { State::Rest(parts, writer) } else { State::End })))
    };
    stream::try_unfold(State::First(batches), step).boxed()
}

/// A type as an SDK reads values back: a name, `{"List": type}` or `{"Struct": columns}`.
fn kind(ty: &DataType) -> Value {
    match ty {
        // A tensor is a flat list of its elements.
        DataType::List(item) | DataType::FixedSizeList(item, _) => value!({"List": kind(item.data_type())}),
        DataType::Struct(fields) => {
            let field = |field: &FieldRef| value!({"name": field.name(), "type": kind(field.data_type())});
            value!({"Struct": fields.iter().map(field).collect::<Vec<_>>()})
        }
        // What refers to a file outside of its row.
        DataType::FixedSizeBinary(52) => "File".into(),
        DataType::Binary | DataType::BinaryView => "Bytes".into(),
        DataType::Utf8View => "Utf8".into(),
        ty => ty.to_string().into(),
    }
}

/// `kind` is the type that the source declares, where there is one.
fn columns(schema: &Schema) -> Result<Vec<u8>> {
    let columns = schema.fields().iter().map(|field| {
        let declared = field.metadata().get("tensorlane.type");
        let declared = declared.and_then(|kind| serde_json::from_str::<Value>(kind).ok());
        let ty = kind(field.data_type());
        value!({"name": field.name(), "type": ty, "nullable": field.is_nullable(), "kind": declared})
    });
    line(&value!({"Columns": columns.collect::<Vec<_>>()}))
}

/// Whether slices of a column share values that a message has whole every time.
fn shares(ty: &DataType) -> bool {
    match ty {
        DataType::Utf8View | DataType::BinaryView | DataType::Dictionary(..) => true,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            shares(item.data_type())
        }
        DataType::Struct(fields) => fields.iter().any(|field| shares(field.data_type())),
        _ => false,
    }
}

/// The batch in slices of about `PART_BYTES`.
fn parts(batch: RecordBatch) -> impl Iterator<Item = RecordBatch> {
    let rows = batch.num_rows();
    let whole = batch.schema().fields().iter().any(|field| shares(field.data_type()));
    let bytes =
        |column: &arrow_array::ArrayRef| column.to_data().get_slice_memory_size().unwrap_or(usize::MAX);
    let bytes = batch.columns().iter().map(bytes).fold(0, usize::saturating_add).max(1);
    let size = if whole { rows } else { rows.saturating_mul(PART_BYTES) / bytes };
    let size = size.clamp(1, rows.max(1));
    (0..rows).step_by(size).map(move |at| batch.slice(at, size.min(rows - at)))
}

/// The rows as lines, each made when it is asked for. JSON can take far more space than Arrow, so a part that
/// gets too long is cut in half.
fn lines(batch: RecordBatch) -> impl Iterator<Item = Result<Bytes>> {
    let mut left: Vec<_> = parts(batch).collect();
    left.reverse();
    std::iter::from_fn(move || {
        loop {
            let part = left.pop()?;
            let rows = part.num_rows();
            match encode(&part, if rows > 1 { PART_BYTES } else { usize::MAX }) {
                Ok(Some(line)) => return Some(Ok(line.into())),
                Ok(None) => {
                    left.push(part.slice(rows / 2, rows - rows / 2));
                    left.push(part.slice(0, rows / 2));
                }
                Err(error) => return Some(Err(error)),
            }
        }
    })
}

/// A line that refuses to get longer than `most`.
struct Capped {
    line: Vec<u8>,
    most: usize,
    full: bool,
}

impl Write for Capped {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.full |= self.line.len().saturating_add(bytes.len()) > self.most;
        if self.full {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.line.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The rows in one line, or `None` if it would be longer than `most`.
fn encode(batch: &RecordBatch, most: usize) -> Result<Option<Vec<u8>>> {
    let mut out = Capped { line: b"{\"Rows\":".to_vec(), most, full: false };
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        .with_encoder_factory(Arc::new(ExactNumbers))
        .build::<_, JsonArray>(&mut out);
    let written = writer.write(batch).and_then(|()| writer.finish());
    drop(writer);
    if out.full {
        return Ok(None);
    }
    written.map_err(runtime)?;
    out.line.extend_from_slice(b"}\n");
    Ok(Some(out.line))
}

/// Numbers that JSON cannot hold become text: integers beyond 2^53, which readers would round, NaN and the
/// infinities. The type of the column says how to read them back.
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

fn float(number: impl serde::Serialize + Into<f64> + Copy, out: &mut Vec<u8>) {
    let wide: f64 = number.into();
    if wide.is_finite() {
        serde_json::to_writer(out, &number).expect("a finite number is JSON");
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
                    integer(values[i] < 0, values[i].unsigned_abs(), out);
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

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, BinaryArray, Float64Array, Int64Array, StringArray};

    use super::*;

    #[test]
    fn large_values_leave_in_small_lines() {
        let batch = |rows: usize, size: usize| {
            let values = BinaryArray::from_iter_values((0..rows).map(|_| vec![7; size]));
            RecordBatch::try_from_iter([("data", Arc::new(values) as ArrayRef)]).unwrap()
        };
        let sizes = |batch| parts(batch).map(|part| part.num_rows()).collect::<Vec<_>>();
        let large = sizes(batch(64, 256 << 10));
        assert!(large.len() >= 4 && large.iter().sum::<usize>() == 64, "{large:?}");
        assert_eq!(sizes(batch(3, PART_BYTES)), [1, 1, 1]);
        assert_eq!(sizes(batch(1000, 1)), [1000]);
        assert_eq!(sizes(batch(0, 1)), [0; 0]);
        // A slice counts only what it shows of a large buffer.
        assert_eq!(sizes(batch(64, 256 << 10).slice(0, 4)), [4]);
    }

    #[test]
    fn values_that_grow_as_text_are_cut_again() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["\u{1}".repeat(1 << 20); 3]));
        let batch = RecordBatch::try_from_iter([("a", text)]).unwrap();
        assert_eq!(parts(batch.clone()).count(), 1);
        let sizes: Vec<_> = lines(batch).map(|line| line.unwrap().len()).collect();
        assert_eq!(sizes.len(), 3, "each of them takes six bytes for one");
        assert!(sizes.iter().all(|size| *size > 6 << 20), "{sizes:?}");
    }

    #[test]
    fn numbers_stay_exact() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(5), None]));
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN, f64::NEG_INFINITY, 0.5]));
        let batch = RecordBatch::try_from_iter([("i", ints), ("f", floats)]).unwrap();
        let line = String::from_utf8(encode(&batch, usize::MAX).unwrap().unwrap()).unwrap();
        let expected =
            r#"{"Rows":[{"i":"-9223372036854775808","f":"NaN"},{"i":5,"f":"-Infinity"},{"i":null,"f":0.5}]}"#;
        assert_eq!(line.trim_end(), expected);
    }

    #[tokio::test]
    async fn an_answer_stops_at_the_limit_of_its_token() {
        let page = || {
            let values: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
            Ok(RecordBatch::try_from_iter([("i", values)]).unwrap())
        };
        let pages = || -> BatchStream { Box::pin(stream::iter([page(), page()])) };
        let count = |limit| async move {
            limited(pages(), Some(limit)).try_collect::<Vec<_>>().await.map(|pages| pages.len())
        };
        assert_eq!(count(4).await, Ok(2));
        assert!(count(3).await.is_err());
        for encode in [json, arrow] {
            let sizes =
                encode(pages()).map_ok(|part| part.len() as u64).try_collect::<Vec<_>>().await.unwrap();
            let rows: u64 = sizes[1..].iter().sum();
            let sent = |limit| bounded(encode(pages()), Some(limit)).try_collect::<Vec<_>>();
            assert_eq!(sent(rows).await.unwrap().len(), sizes.len());
            assert!(sent(rows - 1).await.is_err());
        }
    }
}
