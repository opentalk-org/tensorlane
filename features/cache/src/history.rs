//! Retention of job history: the records of a job that ended before the window, is not
//! pinned, and that nothing kept needs go with its versions.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use fg_catalog::Catalog;
use fg_core::Result;
use fg_system::APPENDED_TABLES;
use fg_tables::Tables;

use crate::gc::tag_job;

/// Remove the history of `ended` (jobs GC collected) that no current definition, kept
/// version or kept call needs; returns the jobs removed.
pub(crate) async fn forget(
    tables: &Tables,
    catalog: &Catalog,
    names: &[String],
    ended: BTreeSet<String>,
) -> Result<Vec<String>> {
    if ended.is_empty() {
        return Ok(Vec::new());
    }
    let defs = fg_system::definitions(catalog).await?;
    let mut kept: BTreeSet<String> = defs.jobs.clone();
    let recipes = catalog.all_recipes().await?;
    let mut latest: BTreeMap<(&str, &str), &fg_catalog::RecipeRow> = BTreeMap::new();
    for r in &recipes {
        let k = (r.table_name.as_str(), r.column.as_str());
        if latest.get(&k).is_none_or(|l| l.defined <= r.defined) {
            latest.insert(k, r);
        }
    }
    kept.extend(latest.values().filter_map(|r| r.job.clone()));
    for name in names {
        let Some(ds) = tables.latest(name).await? else {
            continue;
        };
        for (tag, _) in ds.tags().list().await.map_err(crate::gc::lerr)? {
            kept.extend(tag_job(catalog, &tag).await?);
        }
    }
    // A kept call that continues from another call keeps that call's job.
    let calls = catalog.calls().await?;
    let job_of: HashMap<&str, &str> = calls
        .iter()
        .map(|c| (c.id.as_str(), c.job.as_str()))
        .collect();
    loop {
        let more: Vec<String> = calls
            .iter()
            .filter(|c| kept.contains(&c.job))
            .filter_map(|c| c.base.as_deref().and_then(|b| job_of.get(b)))
            .filter(|j| !kept.contains(**j))
            .map(|j| j.to_string())
            .collect();
        if more.is_empty() {
            break;
        }
        kept.extend(more);
    }
    let forgotten: Vec<String> = ended.into_iter().filter(|j| !kept.contains(j)).collect();
    if forgotten.is_empty() {
        return Ok(forgotten);
    }
    for chunk in forgotten.chunks(500) {
        let list = chunk
            .iter()
            .map(|j| format!("'{}'", j.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",");
        for t in APPENDED_TABLES {
            if tables.latest(t).await?.is_some() {
                tables.delete(t, &format!("job IN ({list})")).await?;
            }
        }
    }
    let gone: BTreeSet<&str> = forgotten.iter().map(String::as_str).collect();
    let ops = catalog.ops().await?;
    let current = defs.ops_current(&ops);
    let ops: Vec<(String, String)> = ops
        .iter()
        .zip(current)
        .filter(|(o, current)| {
            !current
                && o.defined_in_job
                    .as_deref()
                    .is_some_and(|j| gone.contains(j))
        })
        .map(|(o, _)| (o.name.clone(), o.op_key.clone()))
        .collect();
    catalog.forget_ops(&ops).await?;
    let recipes: Vec<(String, String, String)> = recipes
        .iter()
        .filter(|r| {
            r.job.as_deref().is_some_and(|j| gone.contains(j))
                && !latest
                    .get(&(r.table_name.as_str(), r.column.as_str()))
                    .is_some_and(|l| std::ptr::eq(*l, *r))
        })
        .map(|r| (r.table_name.clone(), r.column.clone(), r.version.clone()))
        .collect();
    catalog.forget_recipes(&recipes).await?;
    catalog.forget_jobs(&forgotten).await?;
    Ok(forgotten)
}
