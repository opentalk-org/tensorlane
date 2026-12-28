//! Blob locations are advisory. Logical values and reverse links must
//! ignore those bytes, list padding and children of null lists.
use arrow_array::{
    Array, ArrayRef, FixedSizeBinaryArray, FixedSizeListArray, LargeListArray, ListArray, StructArray,
    cast::AsArray,
};
use std::sync::Arc;
use tl_core::{Digest, Result, invalid};
use tl_run::ArtifactId;

pub fn blob_descriptor(value: &[u8]) -> [u8; 52] {
    let mut id = [0; 52];
    id[..32].copy_from_slice(blake3::hash(value).as_bytes());
    id[44..].copy_from_slice(&(value.len() as u64).to_le_bytes());
    id
}

/// Where a blob was last stored, kept in bytes `[32..44]` of its descriptor.
/// `origin_idx` and `scope_idx` index the tables of the enclosing commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlobHint {
    /// Not stored yet, all bytes zero.
    Pending,
    /// `pack_tag` holds the low 16 bits of the pack ID.
    Packed { origin_idx: u16, scope_idx: u16, offset: u32, pack_tag: u16 },
    /// `generation` names the object and fits in 48 bits.
    Standalone { origin_idx: u16, scope_idx: u16, generation: u64 },
}

/// Read the location hint. Fails on bytes that `write_blob_hint` never
/// produces, for which the caller has to look up the blob by its hash.
pub fn read_blob_hint(descriptor: &[u8; 52]) -> Result<BlobHint> {
    let index = |at: usize| u16::from_le_bytes([descriptor[at], descriptor[at + 1]]);
    let (origin_idx, scope_idx) = (index(34), index(36));
    let mut payload = [0; 8];
    payload[..6].copy_from_slice(&descriptor[38..44]);
    let payload = u64::from_le_bytes(payload);
    match (descriptor[32], descriptor[33]) {
        (0, 0) if (origin_idx, scope_idx, payload) == (0, 0, 0) => Ok(BlobHint::Pending),
        (1, 0) => {
            let (offset, pack_tag) = (payload as u32, (payload >> 32) as u16);
            Ok(BlobHint::Packed { origin_idx, scope_idx, offset, pack_tag })
        }
        (2, 0) if payload != 0 => Ok(BlobHint::Standalone { origin_idx, scope_idx, generation: payload }),
        _ => Err(invalid("unknown blob location hint")),
    }
}

/// Replace the location hint and leave the blob's hash and length alone.
pub fn write_blob_hint(descriptor: &mut [u8; 52], hint: BlobHint) -> Result<()> {
    let (tag, origin_idx, scope_idx, payload) = match hint {
        BlobHint::Pending => (0, 0, 0, 0),
        BlobHint::Packed { origin_idx, scope_idx, offset, pack_tag } => {
            (1, origin_idx, scope_idx, u64::from(pack_tag) << 32 | u64::from(offset))
        }
        BlobHint::Standalone { generation, .. } if generation == 0 || generation >> 48 != 0 => {
            return Err(invalid("standalone blob generation must be 1..(1 << 48)"));
        }
        BlobHint::Standalone { origin_idx, scope_idx, generation } => (2, origin_idx, scope_idx, generation),
    };
    descriptor[32..34].copy_from_slice(&[tag, 0]);
    descriptor[34..36].copy_from_slice(&u16::to_le_bytes(origin_idx));
    descriptor[36..38].copy_from_slice(&u16::to_le_bytes(scope_idx));
    descriptor[38..44].copy_from_slice(&payload.to_le_bytes()[..6]);
    Ok(())
}

#[derive(Clone, Copy)]
pub struct Descriptors<'a> {
    outer: Option<&'a ListArray>,
    values: &'a FixedSizeBinaryArray,
}

impl<'a> Descriptors<'a> {
    pub fn from(array: &'a ArrayRef) -> Option<Self> {
        let outer = array.as_list_opt::<i32>();
        let values = outer.map_or(array, |list| list.values()).as_fixed_size_binary_opt()?;
        (values.value_length() == 52).then_some(Self { outer, values })
    }
    fn len(self) -> usize {
        self.outer.map_or(self.values.len(), |list| list.len())
    }
    fn range(self, row: usize) -> Option<std::ops::Range<usize>> {
        match self.outer {
            None => Some(row..row + 1),
            Some(list) if list.is_null(row) => None,
            Some(list) => {
                let offsets = list.value_offsets();
                Some(offsets[row] as usize..offsets[row + 1] as usize)
            }
        }
    }
    fn item(self, i: usize) -> Option<&'a [u8]> {
        self.values.is_valid(i).then(|| self.values.value(i))
    }
    pub fn column(self) -> ArtifactId {
        let mut d = Digest::new(if self.outer.is_some() { "blob-list-v1" } else { "blob-column-v1" });
        for row in 0..self.len() {
            let Some(items) = self.range(row) else {
                d.add(&[]);
                continue;
            };
            if self.outer.is_some() {
                d.add(&(items.len() as u64).to_le_bytes());
            }
            for i in items {
                if let Some(data) = self.item(i) {
                    d.add(&data[..32]);
                    d.add(&data[44..]);
                } else {
                    d.add(&[]);
                }
            }
        }
        ArtifactId(d.finish())
    }
    pub(crate) fn same(self, row: usize, other: Self, next: usize) -> bool {
        let left = self.range(row);
        let right = other.range(next);
        if left.as_ref().map(|r| r.len()) != right.as_ref().map(|r| r.len()) {
            return false;
        }
        let value = |data: &'a [u8]| (&data[..32], &data[44..]);
        left.into_iter()
            .flatten()
            .zip(right.into_iter().flatten())
            .all(|(i, j)| self.item(i).map(value) == other.item(j).map(value))
    }
}

// Traverse leaves in field order. Return only modified branches and retain the
// original offsets and validity masks. The callback replaces hint bytes only.
pub fn walk_blobs<'a>(
    array: &'a ArrayRef,
    parents: &mut Vec<&'a ArrayRef>,
    visit: &mut impl FnMut(&[&'a ArrayRef], &'a FixedSizeBinaryArray) -> Option<Vec<u8>>,
) -> Option<ArrayRef> {
    if let Some(values) = array.as_fixed_size_binary_opt() {
        if values.value_length() != 52 {
            return None;
        }
        let bytes = visit(parents, values)?;
        return Some(Arc::new(FixedSizeBinaryArray::new(52, bytes.into(), values.nulls().cloned())));
    }
    if let Some(list) = array.as_list_opt::<i32>() {
        parents.push(array);
        let next = walk_blobs(list.values(), parents, visit);
        parents.pop();
        let next = next?;
        let (field, offsets, _, nulls) = list.clone().into_parts();
        return Some(Arc::new(ListArray::new(field, offsets, next, nulls)));
    }
    if let Some(list) = array.as_list_opt::<i64>() {
        parents.push(array);
        let next = walk_blobs(list.values(), parents, visit);
        parents.pop();
        let next = next?;
        let (field, offsets, _, nulls) = list.clone().into_parts();
        return Some(Arc::new(LargeListArray::new(field, offsets, next, nulls)));
    }
    if let Some(list) = array.as_fixed_size_list_opt() {
        parents.push(array);
        let next = walk_blobs(list.values(), parents, visit);
        parents.pop();
        let next = next?;
        let (field, size, _, nulls) = list.clone().into_parts();
        return Some(Arc::new(FixedSizeListArray::new(field, size, next, nulls)));
    }
    let record = array.as_struct_opt()?;
    parents.push(array);
    let mut updated = None;
    for (i, column) in record.columns().iter().enumerate() {
        if let Some(next) = walk_blobs(column, parents, visit) {
            updated.get_or_insert_with(|| record.columns().to_vec())[i] = next;
        }
    }
    parents.pop();
    Some(Arc::new(StructArray::new(record.fields().clone(), updated?, record.nulls().cloned())))
}

type Indices<'a> = Box<dyn Iterator<Item = usize> + 'a>;

// A parent masks the children of a null record or list. A list slice
// may share its full child buffer with rows outside the assigned block.
pub fn blob_leaves(array: &ArrayRef) -> Vec<(&FixedSizeBinaryArray, Indices<'_>)> {
    let mut leaves = Vec::new();
    let _ = walk_blobs(array, &mut Vec::new(), &mut |parents, values| {
        let n = parents.first().map_or_else(|| values.len(), |a| a.len());
        let mut rows: Indices<'_> = Box::new(0..n);
        for &parent in parents {
            if parent.null_count() > 0 {
                rows = Box::new(rows.filter(move |&i| parent.is_valid(i)));
            }
            if let Some(list) = parent.as_list_opt::<i32>() {
                let offsets = list.value_offsets();
                rows = Box::new(rows.flat_map(move |i| offsets[i] as usize..offsets[i + 1] as usize));
            } else if let Some(list) = parent.as_list_opt::<i64>() {
                let offsets = list.value_offsets();
                rows = Box::new(rows.flat_map(move |i| offsets[i] as usize..offsets[i + 1] as usize));
            } else if let Some(list) = parent.as_fixed_size_list_opt() {
                let width = list.value_length() as usize;
                rows = Box::new(rows.flat_map(move |i| i * width..(i + 1) * width));
            }
        }
        if values.null_count() > 0 {
            rows = Box::new(rows.filter(move |&i| values.is_valid(i)));
        }
        leaves.push((values, rows));
        None
    });
    leaves
}

pub fn visible_blobs(array: &ArrayRef) -> impl Iterator<Item = &[u8]> {
    blob_leaves(array).into_iter().flat_map(|(values, rows)| rows.map(move |i| values.value(i)))
}

// For composite values Arrow handles list boundaries, null parents, and
// every non-blob sibling. Only the location bytes need normalizing.
pub(crate) fn logical(array: &ArrayRef) -> Option<ArrayRef> {
    walk_blobs(array, &mut Vec::new(), &mut |_, values| {
        let mut bytes = values.value_data().to_vec();
        for descriptor in bytes.as_chunks_mut::<52>().0 {
            descriptor[32..44].fill(0);
        }
        Some(bytes)
    })
}

#[cfg(test)]
#[path = "tests/hints.rs"]
mod tests;
