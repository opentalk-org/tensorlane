use arrow::array::{Array, StringArray};
use fg_core::Key;

/// The probe of a table's own cells (design §7): input rows and the table's stored cell keys
/// arrive aligned, in position order, so the probe is a merge of the two sequences. Row `i`
/// hits when its stored key is `computed[i]` and its cell was written under `recipe`.
pub fn merge_probe(
    computed: &[Key],
    stored: &StringArray,
    stored_recipe: &StringArray,
    recipe: &str,
) -> Vec<bool> {
    (0..computed.len())
        .map(|i| {
            !stored.is_null(i)
                && !stored_recipe.is_null(i)
                && stored_recipe.value(i) == recipe
                && computed[i].hex_eq(stored.value(i))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hits_only_matching_keys_under_the_recipe() {
        let keys: Vec<Key> = (0..4u8).map(|i| Key::of(&[i])).collect();
        let stored = StringArray::from(vec![
            Some(keys[0].to_hex()),
            Some(Key::of(b"other").to_hex()),
            None,
            Some(keys[3].to_hex()),
        ]);
        let recipes = StringArray::from(vec![Some("r1"), Some("r1"), Some("r1"), Some("r0")]);
        assert_eq!(
            merge_probe(&keys, &stored, &recipes, "r1"),
            vec![true, false, false, false]
        );
    }
}
