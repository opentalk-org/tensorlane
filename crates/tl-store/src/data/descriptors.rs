//! Blob locations are advisory. Logical values and reverse links must
//! ignore those bytes, list padding and children of null lists.
use crate::{Store, blobs::References};
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, ListArray, cast::AsArray};
use std::sync::Arc;
use tl_core::{Digest, Error, Map, Result};
use tl_run::ArtifactId;
use tl_storage::ObjectStore;

#[derive(Clone, Copy)]
pub(crate) struct Descriptors<'a> {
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
    fn indices(self) -> impl Iterator<Item = usize> + 'a {
        (0..self.len()).filter_map(move |i| self.range(i)).flatten().filter(move |&i| self.values.is_valid(i))
    }
    pub fn visible(self) -> impl Iterator<Item = &'a [u8]> {
        self.indices().map(move |i| self.values.value(i))
    }
    fn replace(self, bytes: Vec<u8>) -> Result<ArrayRef> {
        let values = FixedSizeBinaryArray::try_new(52, bytes.into(), self.values.nulls().cloned())
            .map_err(|e| Error::Schema(e.to_string()))?;
        let Some(list) = self.outer else { return Ok(Arc::new(values)) };
        let (field, offsets, _, nulls) = list.clone().into_parts();
        let list = ListArray::try_new(field, offsets, Arc::new(values), nulls)
            .map_err(|e| Error::Schema(e.to_string()))?;
        Ok(Arc::new(list))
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
    pub fn same(self, row: usize, other: Self, next: usize) -> bool {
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

// Arrow equality includes every descriptor byte. Resolve hints across the
// projected block in a single authorized snapshot before exposing its values.
pub(super) fn refresh<S: ObjectStore>(store: &Store<S>, columns: &mut [ArrayRef]) -> Result<()> {
    let mut visible = columns
        .iter()
        .enumerate()
        .filter_map(|(column, array)| Descriptors::from(array).map(|d| (column, d)))
        .flat_map(|(column, d)| d.indices().map(move |i| (column, i, d.values)))
        .peekable();
    if visible.peek().is_none() {
        return Ok(());
    }
    let replacements = store.read(move |tx, fence| {
        let mut replacements = Map::new();
        let mut batch = Vec::new();
        while visible.peek().is_some() {
            let mut refs = References::default();
            for (column, i, values) in visible.by_ref().take(4096) {
                let slot = refs.insert_descriptor(values.value(i))?;
                batch.push((column, i, values, slot));
            }
            let hints = refs.hints(tx, &fence.id)?;
            for (column, i, values, slot) in batch.drain(..) {
                let hint = hints[slot].ok_or_else(|| Error::VersionGone("missing artifact".into()))?;
                if values.value(i)[32..44] != hint {
                    let bytes = replacements.entry(column).or_insert_with(|| values.value_data().to_vec());
                    bytes[i * 52 + 32..i * 52 + 44].copy_from_slice(&hint);
                }
            }
        }
        Ok(replacements)
    })?;
    for (column, bytes) in replacements {
        let data = Descriptors::from(&columns[column]).ok_or(Error::PlanStale)?;
        columns[column] = data.replace(bytes)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/descriptor_hints.rs"]
mod descriptor_hints;
