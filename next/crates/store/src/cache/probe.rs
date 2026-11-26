use arrow::array::{Array, AsArray};
use fg_core::Key;

/// The probe of a table's own cells (design §7): input rows and the table's stored cell keys
/// arrive aligned, in position order, so the probe is a merge of the two sequences. Row `i`
/// hits when its stored key is `computed[i]`. The recipe needs no check of its own: a recipe
/// is its call's key base, and every cell key is hashed under it.
pub fn merge_probe(computed: &[Key], stored: &dyn Array) -> Vec<bool> {
    let Some(k) = stored.as_fixed_size_binary_opt() else {
        return vec![false; computed.len()];
    };
    (0..computed.len())
        .map(|i| k.is_valid(i) && k.value(i) == fg_core::StoredKey::from(computed[i]).0)
        .collect()
}

#[cfg(test)]
mod tests {
    use crate::tables::columns::key_array;

    use super::*;

    #[test]
    fn hits_only_matching_keys() {
        let keys: Vec<Key> = (0..3u8).map(|i| Key::of(&[i])).collect();
        let stored = key_array([Some(keys[0]), Some(Key::of(b"other")), None]);
        assert_eq!(
            merge_probe(&keys, stored.as_ref()),
            vec![true, false, false]
        );
    }
}
