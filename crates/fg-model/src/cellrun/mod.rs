//! Cell runs: the computed cells of one column on one fragment, tagged `(column, op_key)`.
//!
//! A run is a header plus a batch `[__fg_key: fixed_size_binary(16), <column>]`, one row per
//! entry. The header (little-endian): fragment u64, op key 16 B, column (u32 length, UTF-8),
//! entries u32, ranges u32, then each offset range `[start, end)` as two u32, then the failed
//! bitmap, one bit per entry, LSB first. `failed` lists the offsets, a subset of `offsets`, whose
//! call failed; their values are null.

use crate::{Error, Reader, Result, ids::FileId, key::Key, key::WIDTH};
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use std::{ops::Range, sync::Arc};

pub const KEY_COLUMN: &str = "__fg_key";

#[derive(Clone, Debug)]
pub struct CellRun {
    pub fragment: FileId,
    pub column: String,
    pub op_key: Key,
    /// Row offsets in the fragment, strictly increasing.
    pub offsets: Vec<u32>,
    /// The cell key of each entry.
    pub keys: Vec<Key>,
    pub failed: Vec<u32>,
    pub values: ArrayRef,
}

impl PartialEq for CellRun {
    fn eq(&self, o: &CellRun) -> bool {
        let tag = |r: &CellRun| (r.fragment, r.column.clone(), r.op_key);
        let entries = |r: &CellRun| (r.offsets.clone(), r.keys.clone(), r.failed.clone());
        tag(self) == tag(o)
            && entries(self) == entries(o)
            && self.values.to_data() == o.values.to_data()
    }
}

impl CellRun {
    /// `offsets` as maximal ranges.
    pub fn ranges(&self) -> Vec<Range<u32>> {
        let mut out: Vec<Range<u32>> = vec![];
        for &o in &self.offsets {
            match out.last_mut() {
                Some(r) if r.end == o => r.end += 1,
                _ => out.push(o..o + 1),
            }
        }
        out
    }

    /// The header and the batch.
    pub fn encode(&self) -> Result<(Vec<u8>, RecordBatch)> {
        let n = self.offsets.len();
        let increasing = |v: &[u32]| v.is_sorted_by(|a, b| a < b);
        let subset = self
            .failed
            .iter()
            .all(|o| self.offsets.binary_search(o).is_ok());
        if !(increasing(&self.offsets) && increasing(&self.failed) && subset) {
            return Err(Error::Invalid(format!(
                "cell run {}: offsets out of order",
                self.column
            )));
        }
        if self.keys.len() != n || self.values.len() != n {
            return Err(Error::Invalid(format!(
                "cell run {}: {n} offsets, {} keys, {} values",
                self.column,
                self.keys.len(),
                self.values.len()
            )));
        }
        let mut h = self.fragment.0.to_le_bytes().to_vec();
        h.extend(self.op_key.0);
        h.extend((self.column.len() as u32).to_le_bytes());
        h.extend(self.column.as_bytes());
        let ranges = self.ranges();
        for x in [n as u32, ranges.len() as u32]
            .into_iter()
            .chain(ranges.iter().flat_map(|r| [r.start, r.end]))
        {
            h.extend(x.to_le_bytes());
        }
        let mut bitmap = vec![0u8; n.div_ceil(8)];
        for (i, _) in self
            .offsets
            .iter()
            .enumerate()
            .filter(|(_, o)| self.failed.binary_search(o).is_ok())
        {
            bitmap[i / 8] |= 1 << (i % 8);
        }
        h.extend(bitmap);
        let keys = FixedSizeBinaryArray::try_from_iter(self.keys.iter().map(|k| k.0))?;
        let schema = Schema::new(vec![
            Field::new(KEY_COLUMN, DataType::FixedSizeBinary(WIDTH as i32), false),
            Field::new(&self.column, self.values.data_type().clone(), true),
        ]);
        let batch =
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(keys), self.values.clone()])?;
        Ok((h, batch))
    }

    pub fn decode(header: &[u8], batch: &RecordBatch) -> Result<CellRun> {
        let mut r = Reader::new(header, "cell run header");
        let fragment = FileId(r.u64()?);
        let op_key = Key(r.take(WIDTH)?.try_into().unwrap());
        let len = r.u32()? as usize;
        let column =
            String::from_utf8(r.take(len)?.to_vec()).map_err(|_| r.corrupt("column name"))?;
        let n = r.u32()? as usize;
        let mut offsets = Vec::with_capacity(n);
        for _ in 0..r.u32()? {
            offsets.extend(r.u32()?..r.u32()?);
        }
        let bitmap = r.take(n.div_ceil(8))?;
        let failed = offsets
            .iter()
            .enumerate()
            .filter(|(i, _)| bitmap[i / 8] >> (i % 8) & 1 == 1);
        let failed = failed.map(|(_, &o)| o).collect();
        r.end()?;
        let schema = batch.schema();
        let keys = batch.column(0).as_fixed_size_binary_opt();
        let shape = offsets.len() == n && batch.num_rows() == n && batch.num_columns() == 2;
        let (Some(keys), true, true) = (keys, shape, schema.field(1).name() == &column) else {
            return Err(Error::Corrupt(format!(
                "cell run {column}: batch does not match header"
            )));
        };
        let keys = keys
            .iter()
            .map(|k| Key(k.unwrap().try_into().unwrap()))
            .collect();
        let values = batch.column(1).clone();
        Ok(CellRun {
            fragment,
            column,
            op_key,
            offsets,
            keys,
            failed,
            values,
        })
    }
}

#[cfg(test)]
mod tests;
