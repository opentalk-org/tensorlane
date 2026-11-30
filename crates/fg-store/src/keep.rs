//! `keep=` key sets and recipe masks of the overlay. Owner: S-data.

use fg_model::ids::Key;
use fg_model::record::Recipe;
use std::collections::BTreeMap;

/// Per column, the recipe keys whose cells the overlay shows.
pub fn mask(_recipes: &[Recipe], _keeps: &BTreeMap<Key, Vec<Key>>) -> Vec<(String, Vec<Key>)> {
    todo!("S-data")
}
