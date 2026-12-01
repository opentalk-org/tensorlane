//! `keep=` key sets and recipe masks of the overlay. A `keep` is one catalog alias row: the new
//! op key accepts the cells of the keys it keeps, so nothing is rewritten and recording it is O(1).

use crate::Ctx;
use crate::catalog::{Catalog, on};
use fg_model::Result;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::record::{Args, File, Recipe, Time};
use std::collections::BTreeMap;

/// Per computed column (by name), the op keys whose cells the overlay shows: the current
/// recipe's key, then the keys it keeps. A removed recipe shows nothing.
pub fn mask(recipes: &[Recipe], keeps: &BTreeMap<Key, Vec<Key>>) -> Vec<(String, Vec<Key>)> {
    let live = recipes.iter().filter(|r| r.removed.is_none());
    let keys = |r: &Recipe| {
        let kept = keeps.get(&r.op_key).into_iter().flatten().filter(|k| **k != r.op_key);
        std::iter::once(r.op_key).chain(kept.copied()).collect()
    };
    live.map(|r| (r.column_name.clone(), keys(r))).collect()
}

/// `recipes` with one query's pending definitions: column `c` of each `(c, op key)` reads the
/// cells of that key only, as if its recipe were current. Nothing is stored.
pub fn pending(mut recipes: Vec<Recipe>, t: TableId, pending: &[(String, Key)]) -> Vec<Recipe> {
    for (column, op_key) in pending {
        recipes.retain(|r| &r.column_name != column);
        let (job, defined, args, removed) = (None, Time(0), Args::default(), None);
        let (table_id, column_name, recipe) = (t, column.clone(), *op_key);
        recipes.push(Recipe { table_id, column_name, op_key: *op_key, job, defined, args, recipe, removed });
    }
    recipes.sort_by(|a, b| a.column_name.cmp(&b.column_name));
    recipes
}

/// What a cell of `column` on `fragment` reads, as coverage `files_read`: the fragment, then the
/// runs the overlay shows on it of the computed columns `column`'s recipe reads, by id. `files` are
/// those live at the version read; coverage holds while this is unchanged, so a new run of an input
/// column re-opens its readers (results depend only on what was read).
pub fn reads(column: &str, fragment: FileId, recipes: &[Recipe], files: &[File]) -> String {
    let masks = mask(recipes, &BTreeMap::new());
    let recipe = recipes.iter().find(|r| r.column_name == column && r.removed.is_none());
    let args = recipe.map_or(&[][..], |r| &r.args.0[..]);
    let shown = |f: &&File| {
        let (Some(c), Some(k)) = (&f.column_name, f.op_key) else { return false };
        args.contains(c) && masks.iter().any(|(m, keys)| m == c && keys.contains(&k))
    };
    let mut runs: Vec<u64> =
        files.iter().filter(|f| f.fragment == fragment).filter(shown).map(|f| f.id.0).collect();
    runs.sort_unstable();
    let names = std::iter::once(format!("f{}", fragment.0)).chain(runs.iter().map(|r| format!("c{r}")));
    names.collect::<Vec<_>>().join(",")
}

#[cfg(test)]
#[path = "tests/keep.rs"]
mod tests;

/// The fields the ops of `recipes` declare (`Op.returns`), by column: what a column reads as
/// before any cell of it is stored.
pub async fn declared(catalog: &Catalog, recipes: &[Recipe]) -> Result<BTreeMap<String, String>> {
    let keys: Vec<String> = recipes.iter().map(|r| format!("'{}'", r.op_key)).collect();
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let sql = format!(
        "SELECT op_key, returns FROM ops WHERE returns IS NOT NULL AND op_key IN ({})",
        keys.join(",")
    );
    let rows: Vec<(String, String)> =
        on!(catalog, p => sqlx::query_as(sqlx::AssertSqlSafe(sql)).fetch_all(p).await).ctx("catalog")?;
    let of = |r: &Recipe| {
        rows.iter().find(|o| o.0 == r.op_key.to_string()).map(|o| (r.column_name.clone(), o.1.clone()))
    };
    Ok(recipes.iter().filter_map(of).collect())
}

/// The keeps and declared fields of `recipes`, which `OverlayTable::new` takes.
pub(crate) async fn known(
    catalog: &Catalog,
    recipes: &[Recipe],
) -> Result<(BTreeMap<Key, Vec<Key>>, BTreeMap<String, String>)> {
    futures::try_join!(catalog.keep_map(recipes), declared(catalog, recipes))
}

/// `recipes` with each column's op key that of its newest cell run among `files` (oldest first),
/// when it has one: the recipe an earlier version's cells were last computed with.
pub(crate) fn computed(mut recipes: Vec<Recipe>, files: &[File]) -> Vec<Recipe> {
    for r in &mut recipes {
        let runs = files.iter().filter(|f| f.column_name.as_ref() == Some(&r.column_name));
        r.op_key = runs.filter_map(|f| f.op_key).last().unwrap_or(r.op_key);
    }
    recipes
}
