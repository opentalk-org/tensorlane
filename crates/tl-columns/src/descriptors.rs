//! Blob locations are advisory. Logical values and reverse links must
//! ignore those bytes, list padding and children of null lists.
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, ListArray, StructArray, cast::AsArray};
use std::sync::Arc;
use tl_core::Digest;
use tl_run::ArtifactId;

pub fn blob_descriptor(value: &[u8]) -> [u8; 52] {
    let mut id = [0; 52];
    id[..32].copy_from_slice(blake3::hash(value).as_bytes());
    id[44..].copy_from_slice(&(value.len() as u64).to_le_bytes());
    id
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
