//! Arrow results as rows of PostgreSQL.
use std::collections::VecDeque;
use std::fmt::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, SchemaRef};
use bytes::{BufMut, BytesMut};
use tl_core::{Error, Result, invalid, runtime};

use super::binary;
use super::codec::{self, TEXT, frame};

/// Clients read the length of a message as a signed number.
const MAX_ROW_BYTES: usize = i32::MAX as usize;

/// PostgreSQL type and length for an Arrow type.
fn pg_type(ty: &DataType) -> (u32, i16) {
    use DataType as D;
    match ty {
        D::Boolean => (16, 1),
        D::Int8 | D::Int16 | D::UInt8 => (21, 2),
        D::Int32 | D::UInt16 => (23, 4),
        D::Int64 | D::UInt32 => (20, 8),
        D::Float16 | D::Float32 => (700, 4),
        D::Float64 => (701, 8),
        D::Binary | D::LargeBinary | D::FixedSizeBinary(_) | D::BinaryView => (17, -1),
        D::Date32 | D::Date64 => (1082, 4),
        D::Time32(_) | D::Time64(_) => (1083, 8),
        D::Timestamp(_, None) => (1114, 8),
        D::Timestamp(_, Some(_)) => (1184, 8),
        _ => TEXT,
    }
}

/// One column of a batch.
struct Column<'a> {
    array: &'a dyn Array,
    /// Dictionaries and columns without any value have nulls that the array itself does not count.
    valid: Option<BooleanArray>,
    /// `None` for bytes, which PostgreSQL shows in its own way.
    format: Option<ArrayFormatter<'a>>,
    binary: bool,
}

impl<'a> Column<'a> {
    fn new(array: &'a dyn Array, binary: bool, options: &FormatOptions<'a>) -> Result<Self> {
        let bytes = pg_type(array.data_type()) == pg_type(&DataType::Binary);
        let format = (!bytes).then(|| ArrayFormatter::try_new(array, options).map_err(runtime));
        let valid = array.logical_nulls().map(|nulls| nulls.into_inner().into());
        Ok(Self { array, valid, format: format.transpose()?, binary })
    }

    /// Append a value, or as much of it as fits before `end`.
    fn write(&self, out: &mut BytesMut, row: usize, end: usize) -> Result<()> {
        if self.valid.as_ref().is_some_and(|valid| !valid.value(row)) {
            out.put_i32(-1);
            return Ok(());
        }
        codec::cell(out, |out| {
            if self.binary && binary::put(out, self.array, row)? {
                return Ok(());
            }
            let mut text = Text { out, end, full: false };
            let written = match &self.format {
                Some(_) if *self.array.data_type() == DataType::Boolean => {
                    text.write_str(if self.array.as_boolean().value(row) { "t" } else { "f" })
                }
                Some(format) => write!(text, "{}", format.value(row)),
                None if self.binary => text.raw(self.bytes(row)),
                None => text.hex(self.bytes(row)),
            };
            if text.full {
                return Err(too_large());
            }
            written.map_err(|_| runtime("a value has no text"))
        })
    }

    fn bytes(&self, row: usize) -> &[u8] {
        match self.array.data_type() {
            DataType::Binary => self.array.as_binary::<i32>().value(row),
            DataType::LargeBinary => self.array.as_binary::<i64>().value(row),
            DataType::BinaryView => self.array.as_binary_view().value(row),
            _ => self.array.as_fixed_size_binary().value(row),
        }
    }
}

fn too_large() -> Error {
    runtime("query byte budget exceeded by the result as text")
}

/// Writes text before `end` only. Even one value can be far larger as text than in Arrow.
struct Text<'a> {
    out: &'a mut BytesMut,
    end: usize,
    full: bool,
}

impl Text<'_> {
    fn fits(&mut self, length: usize) -> std::fmt::Result {
        self.full |= length > self.end.saturating_sub(self.out.len());
        if self.full { Err(std::fmt::Error) } else { Ok(()) }
    }

    fn raw(&mut self, bytes: &[u8]) -> std::fmt::Result {
        self.fits(bytes.len())?;
        self.out.put_slice(bytes);
        Ok(())
    }

    fn hex(&mut self, bytes: &[u8]) -> std::fmt::Result {
        let length = 2 + 2 * bytes.len();
        self.fits(length)?;
        self.out.reserve(length);
        self.out.put_slice(b"\\x");
        for byte in bytes {
            let digit = |half: u8| b"0123456789abcdef"[usize::from(half)];
            self.out.put_slice(&[digit(byte >> 4), digit(byte & 15)]);
        }
        Ok(())
    }
}

impl std::fmt::Write for Text<'_> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.raw(text.as_bytes())
    }
}

/// A result as messages. Text can be much larger than Arrow, so it is written piece by piece.
pub(super) struct Rows {
    schema: SchemaRef,
    /// What is left. A batch goes as soon as all of it is written.
    batches: VecDeque<RecordBatch>,
    /// Whether the values of each column are binary.
    binary: Vec<bool>,
    /// Rows of the first batch that are written.
    row: usize,
    /// Rows since the client last asked for some.
    rows: usize,
    /// Bytes that all rows together may still take.
    left: usize,
}

impl Rows {
    /// `binary` has an entry for each column, or one for all of them, or none if all are text. Zero means no limit
    /// for `max_bytes`.
    pub fn new(batches: Vec<RecordBatch>, binary: &[bool], max_bytes: u64) -> Result<Self> {
        let schema = batches.first().ok_or_else(|| runtime("the result has no columns"))?.schema();
        let count = schema.fields().len();
        let binary = match binary {
            [] => vec![false; count],
            [all] => vec![*all; count],
            each if each.len() == count => each.to_vec(),
            each => return Err(invalid(format!("{} result formats for {count} columns", each.len()))),
        };
        let left = if max_bytes == 0 { usize::MAX } else { usize::try_from(max_bytes).unwrap_or(usize::MAX) };
        Ok(Self { schema, batches: batches.into(), binary, row: 0, rows: 0, left })
    }

    /// Append the columns.
    pub fn describe(&self, out: &mut BytesMut) -> Result<()> {
        let columns = self.schema.fields().iter().zip(&self.binary);
        codec::columns(
            out,
            columns.map(|(field, binary)| (field.name().as_str(), pg_type(field.data_type()), *binary)),
        )
    }

    /// PostgreSQL types of the columns.
    pub fn types(&self) -> Vec<u32> {
        self.schema.fields().iter().map(|field| pg_type(field.data_type()).0).collect()
    }

    /// Memory of what is left.
    pub fn held(&self) -> u64 {
        self.batches.iter().map(|batch| batch.get_array_memory_size() as u64).sum()
    }

    /// Memory of what is kept for the columns for as long as this exists.
    pub fn columns_held(&self) -> usize {
        self.binary.len() + self.schema.fields().size()
    }

    /// Append rows until `out` holds `enough` bytes, or `max_rows` that the client asked for, or everything that is
    /// left. Zero means all. Returns whether to go on. An error comes after whole rows only.
    pub fn write(&mut self, out: &mut BytesMut, enough: usize, max_rows: usize) -> Result<bool> {
        let options = FormatOptions::default()
            .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.f"))
            .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.f%:z"));
        while let Some(batch) = self.batches.front().cloned() {
            let count =
                i16::try_from(batch.num_columns()).map_err(|_| invalid("too many columns in result"))?;
            let columns = batch.columns().iter().zip(&self.binary);
            let columns = columns.map(|(array, binary)| Column::new(array.as_ref(), *binary, &options));
            let columns = columns.collect::<Result<Vec<_>>>()?;
            while self.row < batch.num_rows() {
                if max_rows > 0 && self.rows == max_rows {
                    self.rows = 0;
                    codec::signal(out, b's')?;
                    return Ok(false);
                }
                if out.len() >= enough {
                    return Ok(true);
                }
                let start = out.len();
                let end = start.saturating_add(self.left.min(MAX_ROW_BYTES));
                frame(out, b'D', |out| {
                    out.put_i16(count);
                    columns.iter().try_for_each(|column| column.write(out, self.row, end))?;
                    if out.len() > end { Err(too_large()) } else { Ok(()) }
                })?;
                self.left -= out.len() - start;
                self.row += 1;
                self.rows += 1;
            }
            self.batches.pop_front();
            self.row = 0;
        }
        codec::selected(out, std::mem::take(&mut self.rows))?;
        Ok(false)
    }
}
