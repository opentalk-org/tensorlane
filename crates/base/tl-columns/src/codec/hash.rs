//! Logical identities of columns and keys, and comparison of single values.
use super::{D, failure};
use crate::descriptors::{Descriptors, logical};
use arrow_array::{
    Array, ArrayRef, Float64Array, OffsetSizeTrait,
    builder::BooleanBufferBuilder,
    cast::AsArray,
    types::{BinaryType, ByteArrayType, Float64Type, LargeBinaryType, LargeUtf8Type, Utf8Type},
};
use arrow_buffer::{BooleanBuffer, ToByteSlice};
use arrow_row::{RowConverter, SortField};
use arrow_schema::Field;
use std::{ops::Range, sync::Arc};
use tl_core::{Digest, Hash, Result, invalid};
use tl_run::ArtifactId;

/// Identify a column by its Arrow type and visible values. Offsets of a slice,
/// bytes behind nulls and blob location hints never matter. Float bits and
/// the timestamp zone do.
pub fn column_id(array: &ArrayRef) -> Result<ArtifactId> {
    let mut values = Values { hasher: blake3::Hasher::new(), pending: Vec::with_capacity(BATCH) };
    let mut rows = Vec::new();
    push(&mut rows, 0..array.len());
    values.array(array, &rows)?;
    let mut digest = Digest::new("column-arrow-buffer-v1");
    hash_type(array.data_type(), &mut digest);
    digest.add(&(array.len() as u64).to_le_bytes());
    digest.add(values.finish().as_bytes());
    Ok(ArtifactId(digest.finish()))
}

// Canonical recursive type framing with sorted field metadata (never HashMap Debug order).
fn hash_field(field: &Field, out: &mut Digest) {
    out.add(field.name().as_bytes());
    out.add(&[u8::from(field.is_nullable())]);
    hash_type(field.data_type(), out);
    let mut meta: Vec<(&str, &str)> =
        field.metadata().iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    meta.sort_unstable();
    out.add(&(meta.len() as u64).to_le_bytes());
    for (k, v) in meta {
        out.add(k.as_bytes());
        out.add(v.as_bytes());
    }
}

fn hash_type(ty: &D, out: &mut Digest) {
    match ty {
        D::List(f) => {
            out.add(b"List");
            hash_field(f, out);
        }
        D::LargeList(f) => {
            out.add(b"LargeList");
            hash_field(f, out);
        }
        D::ListView(f) => {
            out.add(b"ListView");
            hash_field(f, out);
        }
        D::LargeListView(f) => {
            out.add(b"LargeListView");
            hash_field(f, out);
        }
        D::FixedSizeList(f, n) => {
            out.add(b"FixedSizeList");
            out.add(&n.to_le_bytes());
            hash_field(f, out);
        }
        D::Struct(fields) => {
            out.add(b"Struct");
            out.add(&(fields.len() as u64).to_le_bytes());
            for f in fields {
                hash_field(f, out);
            }
        }
        D::Map(f, sorted) => {
            out.add(b"Map");
            out.add(&[u8::from(*sorted)]);
            hash_field(f, out);
        }
        D::Dictionary(k, v) => {
            out.add(b"Dictionary");
            hash_type(k, out);
            hash_type(v, out);
        }
        D::RunEndEncoded(r, v) => {
            out.add(b"RunEndEncoded");
            hash_field(r, out);
            hash_field(v, out);
        }
        D::Union(fields, mode) => {
            out.add(b"Union");
            out.add(format!("{mode:?}").as_bytes());
            out.add(&(fields.len() as u64).to_le_bytes());
            for (id, f) in fields.iter() {
                out.add(&[id as u8]);
                hash_field(f, out);
            }
        }
        // Primitive/leaf types contain no `Field` or `HashMap`, so Debug is deterministic.
        leaf => {
            out.add(b"Leaf");
            out.add(format!("{leaf:?}").as_bytes());
        }
    }
}

// BLAKE3 needs long inputs to use every SIMD lane.
const BATCH: usize = 64 << 10;

/// Hashes Arrow buffers of a known type and length. Each array contributes
/// its validity, then the values at valid positions only. Validity and list
/// lengths precede the values they delimit, so no two columns share a stream.
/// Values are hashed as stored, which is little-endian on every target.
struct Values {
    hasher: blake3::Hasher,
    pending: Vec<u8>,
}

/// Non-empty, ascending and non-adjacent row ranges of an array.
type Rows = Vec<Range<usize>>;

fn push(rows: &mut Rows, next: Range<usize>) {
    match rows.last_mut() {
        _ if next.is_empty() => {}
        Some(last) if last.end == next.start => last.end = next.end,
        _ => rows.push(next),
    }
}

fn count(rows: &[Range<usize>]) -> usize {
    rows.iter().map(|r| r.len()).sum()
}

impl Values {
    fn finish(mut self) -> blake3::Hash {
        self.hasher.update(&self.pending);
        self.hasher.finalize()
    }

    fn add(&mut self, bytes: &[u8]) {
        if self.pending.len() + bytes.len() > BATCH {
            self.hasher.update(&self.pending);
            self.pending.clear();
        }
        if bytes.len() < BATCH {
            self.pending.extend_from_slice(bytes);
        } else {
            self.hasher.update(bytes);
        }
    }

    // Repack to offset zero with cleared padding bits.
    fn bits(&mut self, bits: &BooleanBuffer, rows: &[Range<usize>]) {
        let packed = if let [only] = rows {
            bits.slice(only.start, only.len())
        } else {
            let mut packed = BooleanBufferBuilder::new(count(rows));
            rows.iter().for_each(|r| packed.append_buffer(&bits.slice(r.start, r.len())));
            packed.finish()
        };
        packed.bit_chunks().iter_padded().for_each(|word| self.add(&word.to_le_bytes()));
    }

    // Returns the valid part of `rows` when some of them are null.
    fn validity(&mut self, array: &dyn Array, rows: &[Range<usize>]) -> Option<Rows> {
        let nulls = array.logical_nulls().filter(|nulls| nulls.null_count() > 0);
        let visible = nulls.as_ref().map(|nulls| {
            let mut visible = Rows::new();
            for r in rows {
                for (start, end) in nulls.inner().slice(r.start, r.len()).set_slices() {
                    push(&mut visible, r.start + start..r.start + end);
                }
            }
            visible
        });
        let visible = visible.filter(|visible| count(visible) < count(rows));
        self.add(&[visible.is_some() as u8]);
        if let (Some(_), Some(nulls)) = (&visible, &nulls) {
            self.bits(nulls.inner(), rows);
        }
        visible
    }

    fn fixed(&mut self, bytes: &[u8], width: usize, rows: &[Range<usize>]) {
        rows.iter().for_each(|r| self.add(&bytes[r.start * width..r.end * width]));
    }

    // Hash where each row ends, counted from the first visible item. Returns
    // the items of all rows.
    fn ends<O: OffsetSizeTrait>(&mut self, offsets: &[O], rows: &[Range<usize>]) -> Rows {
        let mut items = Rows::new();
        let mut ends = Vec::with_capacity(count(rows));
        let mut total = O::zero();
        for r in rows {
            let (start, end) = (offsets[r.start], offsets[r.end]);
            ends.extend(offsets[r.start + 1..=r.end].iter().map(|&offset| offset - start + total));
            total += end - start;
            push(&mut items, start.as_usize()..end.as_usize());
        }
        self.add(ends.to_byte_slice());
        items
    }

    fn bytes<T: ByteArrayType>(&mut self, array: &dyn Array, rows: &[Range<usize>]) {
        let array = array.as_bytes::<T>();
        let items = self.ends(array.value_offsets(), rows);
        self.fixed(array.value_data(), 1, &items);
    }

    fn array(&mut self, array: &dyn Array, rows: &[Range<usize>]) -> Result<()> {
        let visible = self.validity(array, rows);
        let rows = visible.as_deref().unwrap_or(rows);
        match array.data_type() {
            D::Null => {}
            D::Boolean => self.bits(array.as_boolean().values(), rows),
            D::Utf8 => self.bytes::<Utf8Type>(array, rows),
            D::LargeUtf8 => self.bytes::<LargeUtf8Type>(array, rows),
            D::Binary => self.bytes::<BinaryType>(array, rows),
            D::LargeBinary => self.bytes::<LargeBinaryType>(array, rows),
            D::FixedSizeBinary(52) => {
                let values = array.as_fixed_size_binary();
                for value in rows.iter().cloned().flatten().map(|i| values.value(i)) {
                    self.add(&value[..32]);
                    self.add(&value[44..]);
                }
            }
            D::FixedSizeBinary(width) => {
                self.fixed(array.as_fixed_size_binary().value_data(), *width as usize, rows)
            }
            D::List(_) => {
                let list = array.as_list::<i32>();
                let items = self.ends(list.value_offsets(), rows);
                self.array(list.values(), &items)?;
            }
            D::LargeList(_) => {
                let list = array.as_list::<i64>();
                let items = self.ends(list.value_offsets(), rows);
                self.array(list.values(), &items)?;
            }
            D::FixedSizeList(_, width) => {
                let mut items = Rows::new();
                let width = *width as usize;
                rows.iter().for_each(|r| push(&mut items, r.start * width..r.end * width));
                self.array(array.as_fixed_size_list().values(), &items)?;
            }
            D::Struct(_) => {
                for column in array.as_struct().columns() {
                    self.array(column, rows)?;
                }
            }
            ty => match ty.primitive_width() {
                Some(width) => {
                    let data = array.to_data();
                    self.fixed(&data.buffers()[0].as_slice()[data.offset() * width..], width, rows);
                }
                None => self.encoded(array, rows)?,
            },
        }
        Ok(())
    }

    // Views, dictionaries, maps and other layouts that no stored type uses.
    // Arrow's row format is canonical for them but would include blob hints.
    fn encoded(&mut self, array: &dyn Array, rows: &[Range<usize>]) -> Result<()> {
        if holds_descriptor(array.data_type()) {
            return Err(invalid("blob descriptors need a list or record column"));
        }
        let converter =
            RowConverter::new(vec![SortField::new(array.data_type().clone())]).map_err(failure)?;
        let encoded = converter.convert_columns(&[array.slice(0, array.len())]).map_err(failure)?;
        for i in rows.iter().cloned().flatten() {
            let row = encoded.row(i);
            self.add(&(row.as_ref().len() as u64).to_le_bytes());
            self.add(row.as_ref());
        }
        Ok(())
    }
}

fn holds_descriptor(ty: &D) -> bool {
    match ty {
        D::FixedSizeBinary(52) => true,
        D::Dictionary(_, values) => holds_descriptor(values),
        D::List(f) | D::LargeList(f) | D::ListView(f) | D::LargeListView(f) => {
            holds_descriptor(f.data_type())
        }
        D::FixedSizeList(f, _) | D::Map(f, _) | D::RunEndEncoded(_, f) => holds_descriptor(f.data_type()),
        D::Struct(fields) => fields.iter().any(|f| holds_descriptor(f.data_type())),
        D::Union(fields, _) => fields.iter().any(|(_, f)| holds_descriptor(f.data_type())),
        _ => false,
    }
}

/// Hash one key per row. Signed zeros are the same key, and so are equal
/// instants with and without a zone. Rejects null and non-finite keys.
pub fn hash_rows(arrays: &[ArrayRef]) -> Result<Vec<Hash>> {
    if arrays.is_empty() {
        return Ok(vec![]);
    }
    let mut cols = Vec::new();
    for a in arrays {
        if a.null_count() > 0 {
            return Err(invalid("null key"));
        }
        if a.data_type() != &D::Float64 {
            cols.push(a.clone());
            continue;
        }
        let vals = a.as_primitive::<Float64Type>().values();
        if vals.iter().any(|v| !v.is_finite()) {
            return Err(invalid("non-finite key"));
        }
        cols.push(Arc::new(Float64Array::from_iter_values(
            vals.iter().map(|&v| if v == 0. { 0. } else { v }),
        )));
    }
    let fields = cols.iter().map(|a| SortField::new(a.data_type().clone())).collect();
    let converter = RowConverter::new(fields).map_err(failure)?;
    let rows = converter.convert_columns(&cols).map_err(failure)?;
    let mut key_digest = Digest::new("key-schema-v1");
    for c in cols {
        // Stored timestamps have no zone and worker output names UTC. Both
        // are the same instants, so they must be the same keys.
        let ty = match c.data_type() {
            D::Timestamp(unit, _) => D::Timestamp(*unit, None),
            ty => ty.clone(),
        };
        hash_type(&ty, &mut key_digest);
    }
    let key = key_digest.finish();
    Ok(rows.iter().map(|r| tl_core::digest("key-arrow-row-59", [key.as_bytes(), r.as_ref()])).collect())
}

/// Compare logical values at the selected positions. Preserve float bits,
/// compare nulls by validity and ignore replaceable blob location hints.
pub fn mark_changes(old: &ArrayRef, new: &ArrayRef, positions: &[u64], changed: &mut [bool]) -> bool {
    let descriptors = Descriptors::from(old).zip(Descriptors::from(new));
    let data = |array: &ArrayRef| {
        let normalized = if descriptors.is_none() { logical(array) } else { None };
        normalized.as_ref().unwrap_or(array).to_data()
    };
    let left = data(old);
    let right = data(new);
    let mut any = false;
    for (n, &pos) in positions.iter().enumerate() {
        let i = pos as usize;
        let differs = match descriptors {
            Some((a, b)) => !a.same(i, b, n),
            _ => left.slice(i, 1) != right.slice(n, 1),
        };
        changed[n] |= differs;
        any |= differs;
    }
    any
}
