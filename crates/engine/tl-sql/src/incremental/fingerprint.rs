//! Identify the exact rows of a key partition. Equal rows have one identity,
//! whatever pages, offsets or validity buffers hold them.
use super::Pages;
use arrow_array::{
    Array, ArrayRef, BooleanArray, GenericByteArray, RecordBatch, UInt32Array, cast::AsArray,
    types::ByteArrayType,
};
use datafusion::arrow::{
    compute::take,
    datatypes::{
        ArrowNativeType, BinaryType, DataType, Float64Type, Int64Type, TimeUnit, TimestampMicrosecondType,
        ToByteSlice, Utf8Type,
    },
};
use tl_core::{Digest, Error, Hash, Result, runtime};

/// Bind the scope and the exact rows of every side.
pub(super) fn prove(scope: &str, sides: &[Pages]) -> Result<Hash> {
    let mut digest = Digest::new("sql-key-inputs-v3");
    digest.add(scope.as_bytes());
    for pages in sides {
        let rows: usize = pages.iter().map(|page| page.num_rows()).sum();
        digest.add(&(rows as u64).to_le_bytes());
        for column in 0..pages.first().filter(|_| rows > 0).map_or(0, RecordBatch::num_columns) {
            let slices: Vec<_> = pages.iter().map(|page| page.column(column).clone()).collect();
            let mut bytes = Bytes::default();
            bytes.column(&slices)?;
            digest.add(&bytes.finish());
        }
    }
    Ok(digest.finish())
}

/// One column as a single run of bytes: row count, validity, lengths, values.
/// With the type fixed by the scope, equal bytes mean equal values. The frame
/// covers the whole run, so no page boundary leaves a trace.
#[derive(Default)]
struct Bytes {
    hasher: blake3::Hasher,
    // Lengths and bits gather here: the hasher is slow on tiny updates.
    small: Vec<u8>,
    length: u64,
}

const SMALL: usize = 4096;

impl Bytes {
    fn add(&mut self, bytes: &[u8]) {
        self.length += bytes.len() as u64;
        if self.small.len() + bytes.len() > SMALL {
            self.hasher.update(&self.small);
            self.small.clear();
        }
        if bytes.len() > SMALL {
            self.hasher.update(bytes);
        } else {
            self.small.extend_from_slice(bytes);
        }
    }

    fn finish(mut self) -> [u8; 40] {
        self.hasher.update(&self.small);
        let mut frame = [0; 40];
        frame[..8].copy_from_slice(&self.length.to_le_bytes());
        frame[8..].copy_from_slice(self.hasher.finalize().as_bytes());
        frame
    }

    fn bits(&mut self, bits: impl Iterator<Item = bool>) {
        let (mut byte, mut count) = (0u8, 0);
        for bit in bits {
            byte |= u8::from(bit) << count;
            count += 1;
            if count == 8 {
                self.add(&[byte]);
                (byte, count) = (0, 0);
            }
        }
        if count > 0 {
            self.add(&[byte]);
        }
    }

    fn column(&mut self, slices: &[ArrayRef]) -> Result<()> {
        let rows: usize = slices.iter().map(|slice| slice.len()).sum();
        self.add(&(rows as u64).to_le_bytes());
        let Some(first) = slices.first().filter(|_| rows > 0) else { return Ok(()) };
        let nulls = slices.iter().any(|slice| slice.null_count() > 0);
        self.add(&[u8::from(nulls)]);
        if nulls {
            self.bits(slices.iter().flat_map(|slice| (0..slice.len()).map(|row| slice.is_valid(row))));
        }
        match first.data_type() {
            DataType::Int64 => {
                slices.iter().for_each(|s| self.words(s, s.as_primitive::<Int64Type>().values()))
            }
            // The bits of a float tell -0.0 from 0.0 and keep a NaN's payload.
            DataType::Float64 => {
                slices.iter().for_each(|s| self.words(s, s.as_primitive::<Float64Type>().values()));
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => slices
                .iter()
                .for_each(|s| self.words(s, s.as_primitive::<TimestampMicrosecondType>().values())),
            DataType::Boolean => {
                let value = |s: &BooleanArray, row| s.is_valid(row) && s.value(row);
                self.bits(
                    slices
                        .iter()
                        .map(|s| s.as_boolean())
                        .flat_map(|s| (0..s.len()).map(move |r| value(s, r))),
                );
            }
            DataType::Utf8 => self.strings(slices.iter().map(|s| s.as_bytes::<Utf8Type>())),
            DataType::Binary => self.strings(slices.iter().map(|s| s.as_bytes::<BinaryType>())),
            DataType::List(_) => {
                let mut items = Vec::new();
                for list in slices.iter().map(|s| s.as_list::<i32>()) {
                    self.lengths(list.offsets(), list);
                    runs(list.offsets(), list, |start, end| {
                        items.push(list.values().slice(start, end - start))
                    });
                }
                self.column(&items)?;
            }
            DataType::Struct(fields) => {
                let mut children = vec![Vec::with_capacity(slices.len()); fields.len()];
                for record in slices.iter().map(|s| s.as_struct()) {
                    let valid = (record.null_count() > 0).then(|| {
                        let rows = (0u32..).take(record.len());
                        UInt32Array::from_iter_values(rows.filter(|&row| record.is_valid(row as usize)))
                    });
                    for (child, values) in children.iter_mut().zip(record.columns()) {
                        child.push(match &valid {
                            Some(rows) => take(values, rows, None).map_err(runtime)?,
                            None => values.clone(),
                        });
                    }
                }
                for child in &children {
                    self.column(child)?;
                }
            }
            // `carried` admits no other type to a key partition.
            _ => return Err(Error::PlanStale),
        }
        Ok(())
    }

    /// Eight bytes for each row. What a null slot holds is not a value.
    fn words<T: ArrowNativeType>(&mut self, array: &ArrayRef, values: &[T]) {
        let bytes = values.to_byte_slice();
        if array.null_count() == 0 {
            return self.add(bytes);
        }
        for (row, word) in bytes.chunks_exact(size_of::<T>()).enumerate() {
            self.add(if array.is_valid(row) { word } else { &[0; 8] });
        }
    }

    fn lengths(&mut self, offsets: &[i32], array: &dyn Array) {
        for (row, pair) in offsets.windows(2).enumerate() {
            let length = if array.is_valid(row) { pair[1] - pair[0] } else { 0 };
            self.add(&length.to_le_bytes());
        }
    }

    fn strings<'a, T: ByteArrayType<Offset = i32>>(
        &mut self,
        slices: impl Iterator<Item = &'a GenericByteArray<T>> + Clone,
    ) {
        for slice in slices.clone() {
            self.lengths(slice.offsets(), slice);
        }
        for slice in slices {
            runs(slice.offsets(), slice, |start, end| self.add(&slice.value_data()[start..end]));
        }
    }
}

/// The longest ranges of items without those behind a null row.
fn runs(offsets: &[i32], array: &dyn Array, mut run: impl FnMut(usize, usize)) {
    let mut start = offsets[0];
    if array.null_count() > 0 {
        for (row, pair) in offsets.windows(2).enumerate() {
            if array.is_null(row) && pair[0] != pair[1] {
                if start < pair[0] {
                    run(start as usize, pair[0] as usize);
                }
                start = pair[1];
            }
        }
    }
    let end = offsets[array.len()];
    if start < end {
        run(start as usize, end as usize);
    }
}

#[cfg(test)]
#[path = "tests/fingerprint.rs"]
mod tests;
