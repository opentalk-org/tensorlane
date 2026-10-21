use arrow::array::{Array, AsArray};
use fg_core::Key;

/// The probe of a table's own cells (design §7): input rows and the table's stored cell keys
/// arrive aligned, in position order, so the probe is a merge of the two sequences. Row `i`
/// hits when its stored key is `computed[i]` and its cell was written under `recipe`.
pub fn merge_probe(
    computed: &[Key],
    stored: &dyn Array,
    stored_recipe: &dyn Array,
    recipe: &Key,
) -> Vec<bool> {
    let (Some(k), Some(r)) = (
        stored.as_fixed_size_binary_opt(),
        stored_recipe.as_fixed_size_binary_opt(),
    ) else {
        return vec![false; computed.len()];
    };
    (0..computed.len())
        .map(|i| {
            k.is_valid(i) && r.is_valid(i) && r.value(i) == recipe.0 && k.value(i) == computed[i].0
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use fg_tables::key_array;

    use super::*;

    #[test]
    fn hits_only_matching_keys_under_the_recipe() {
        let keys: Vec<Key> = (0..4u8).map(|i| Key::of(&[i])).collect();
        let stored = key_array([Some(keys[0]), Some(Key::of(b"other")), None, Some(keys[3])]);
        let (r1, r0) = (Key::of(b"r1"), Key::of(b"r0"));
        let recipes = key_array([Some(r1), Some(r1), Some(r1), Some(r0)]);
        assert_eq!(
            merge_probe(&keys, stored.as_ref(), recipes.as_ref(), &r1),
            vec![true, false, false, false]
        );
    }
}
