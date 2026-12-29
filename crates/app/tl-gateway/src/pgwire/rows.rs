//! Arrow results as PostgreSQL text.
use std::fmt::Write as _;

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use bytes::{BufMut, BytesMut};
use tl_core::{Error, Result, invalid, runtime};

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
}

impl<'a> Column<'a> {
    fn new(array: &'a dyn Array, options: &FormatOptions<'a>) -> Result<Self> {
        let bytes = pg_type(array.data_type()) == pg_type(&DataType::Binary);
        let format = (!bytes).then(|| ArrayFormatter::try_new(array, options).map_err(runtime));
        let valid = array.logical_nulls().map(|nulls| nulls.into_inner().into());
        Ok(Self { array, valid, format: format.transpose()? })
    }

    /// Append a value, or as much of it as fits before `end`.
    fn write(&self, out: &mut BytesMut, row: usize, end: usize) -> Result<()> {
        if self.valid.as_ref().is_some_and(|valid| !valid.value(row)) {
            out.put_i32(-1);
            return Ok(());
        }
        codec::cell(out, |out| {
            let mut text = Text { out, end, full: false };
            let written = match &self.format {
                Some(format) => write!(text, "{}", format.value(row)),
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
        self.fits(text.len())?;
        self.out.put_slice(text.as_bytes());
        Ok(())
    }
}

/// A result as messages. Text can be much larger than Arrow, so it is written piece by piece.
pub(super) struct Reply<'a> {
    batches: &'a [RecordBatch],
    /// Rows of the first batch that are written.
    row: usize,
    rows: usize,
    /// Bytes that all rows together may still take.
    left: usize,
}

impl<'a> Reply<'a> {
    /// Append the columns. Zero means no limit for `max_bytes`.
    pub fn start(out: &mut BytesMut, batches: &'a [RecordBatch], max_bytes: u64) -> Result<Self> {
        if let Some(first) = batches.first() {
            let schema = first.schema_ref();
            let fields = schema.fields().iter();
            codec::columns(out, fields.map(|field| (field.name().as_str(), pg_type(field.data_type()))))?;
        }
        let left = if max_bytes == 0 { usize::MAX } else { usize::try_from(max_bytes).unwrap_or(usize::MAX) };
        Ok(Self { batches, row: 0, rows: 0, left })
    }

    /// Append rows until `out` holds `enough` bytes, or everything that is left. Returns whether there is more.
    /// An error comes after whole rows only.
    pub fn write(&mut self, out: &mut BytesMut, enough: usize) -> Result<bool> {
        let options = FormatOptions::default();
        while let [batch, rest @ ..] = self.batches {
            let count =
                i16::try_from(batch.num_columns()).map_err(|_| invalid("too many columns in result"))?;
            let columns = batch.columns().iter().map(|array| Column::new(array.as_ref(), &options));
            let columns = columns.collect::<Result<Vec<_>>>()?;
            while self.row < batch.num_rows() {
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
            (self.batches, self.row) = (rest, 0);
        }
        codec::selected(out, self.rows)?;
        Ok(false)
    }
}
