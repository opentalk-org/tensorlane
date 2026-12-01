//! `keep=` key sets and recipe masks of the overlay. A `keep` is one catalog alias row: the new
//! op key accepts the cells of the keys it keeps, so nothing is rewritten and recording it is O(1).
//! Also what coverage holds: what a cell reads (`reads`), and runs that complete a fragment together.

use crate::Ctx;
use crate::catalog::{Catalog, on};
use crate::tables::FileRef;
use arrow_array::cast::AsArray;
use fg_model::ids::{FileId, Key, TableId};
use fg_model::record::{Args, File, Recipe, Time};
use fg_model::{Error, Result};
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

/// Whether the live cell runs (`live`) of new run `f`'s fragment, column and op key, under its
/// recipe, together hold a successful cell for each of the fragment's `rows` rows, the newest run
/// per row winning: a lease writing the cells of a fragment it made flushes them over rounds, and
/// the round that completes them covers it. Distinct offsets count, so overlapping runs never add
/// up twice. Each run's offsets (`fg.cellrun` schema metadata) and failed column are read from
/// its file, and only when two or more runs could add up to the fragment.
pub async fn together(store: &crate::objstore::Store, f: &FileRef, live: &[File], rows: u64) -> Result<bool> {
    use crate::tables::{FileKind, file_path, open, read_columns};
    use fg_model::formats::{CELLRUN_META, FAILED_COLUMN};
    let FileKind::Cells { fragment, column, op_key, failed: 0, .. } = &f.kind else { return Ok(false) };
    let same = |l: &&File| l.fragment == *fragment && l.column_name.as_ref() == Some(column);
    let mut runs: Vec<&File> = live.iter().filter(same).filter(|l| l.op_key == Some(*op_key)).collect();
    if runs.len() < 2 || runs.iter().map(|r| r.rows).sum::<u64>() < rows {
        return Ok(false);
    }
    runs.sort_by_key(|r| (r.version, r.id));
    let read = runs.iter().map(|r| async move {
        let corrupt = |e: &dyn std::fmt::Display| Error::Corrupt(format!("cell run {}: {e}", r.id.0));
        let reader = open(store, &file_path(store, r.table_id, &format!("c{}", r.id.0)), r.size).await?;
        let schema = arrow_schema::Schema::from(reader.schema().as_ref());
        let meta = schema.metadata().get(CELLRUN_META).ok_or_else(|| corrupt(&"no metadata"))?;
        let meta: serde_json::Value = serde_json::from_str(meta).map_err(|e| corrupt(&e))?;
        let spans: Vec<(u32, u32)> =
            serde_json::from_value(meta["ranges"].clone()).map_err(|e| corrupt(&e))?;
        let failed = read_columns(&reader, &[FAILED_COLUMN]).await?.column(0).as_boolean().clone();
        Ok::<_, Error>((r.id, meta["recipe"].clone(), spans, failed))
    });
    let read = futures::future::try_join_all(read).await?;
    let recipe = read.iter().find(|r| r.0 == f.id).map(|r| r.1.clone());
    let mut held = vec![false; rows as usize];
    for (_, _, spans, failed) in read.iter().filter(|r| Some(&r.1) == recipe.as_ref()) {
        for (e, o) in spans.iter().flat_map(|&(lo, hi)| lo..hi).enumerate() {
            if let Some(cell) = held.get_mut(o as usize) {
                *cell = !failed.value(e);
            }
        }
    }
    Ok(held.into_iter().all(|c| c))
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
