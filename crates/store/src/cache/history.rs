//! Job history: the records of a job go with its versions, at retention (`forget`) or when
//! the job is dropped (`drop_job`), unless something kept needs it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::catalog::{Catalog, RecipeRow};
use crate::system::{APPENDED_TABLES, Definitions};
use crate::tables::Tables;
use fg_core::{Error, Result};

use crate::cache::gc::{lerr, tag_job};

/// Why the jobs something kept needs are needed, by job.
struct Needs {
    defs: Definitions,
    recipes: Vec<RecipeRow>,
    why: BTreeMap<String, String>,
}

impl Needs {
    /// A current definition comes from the job's graph or its latest recipe of a column; a
    /// tag (`job-…`, or `call-…` of one of its calls) names one of its versions, of every
    /// version when `older_tags`, else of a table's latest (a cache's latest is named by
    /// nothing that reads it); or a call of a needed job continues from one of its calls.
    async fn of(
        tables: &Tables,
        catalog: &Catalog,
        names: &[String],
        older_tags: bool,
    ) -> Result<Needs> {
        let defs = crate::system::definitions(catalog).await?;
        let mut why: BTreeMap<String, String> = BTreeMap::new();
        for (job, table) in &defs.jobs {
            why.insert(
                job.clone(),
                format!("the current definition of {table} comes from it"),
            );
        }
        let recipes = catalog.all_recipes().await?;
        for r in latest_recipes(&recipes).values() {
            if let Some(job) = &r.job {
                why.entry(job.clone()).or_insert_with(|| {
                    format!(
                        "it recorded the current recipe of {}.{}",
                        r.table_name, r.column
                    )
                });
            }
        }
        for name in names {
            let Some(ds) = tables.latest(name).await? else {
                continue;
            };
            let latest = ds.version().version;
            for (tag, contents) in ds.tags().list().await.map_err(lerr)? {
                if (older_tags || (contents.version == latest && !name.starts_with("cache:")))
                    && let Some(job) = tag_job(catalog, &tag).await?
                {
                    why.entry(job)
                        .or_insert_with(|| format!("it wrote the latest version of {name}"));
                }
            }
        }
        let calls = catalog.calls().await?;
        let job_of: HashMap<&str, &str> = calls
            .iter()
            .map(|c| (c.id.as_str(), c.job.as_str()))
            .collect();
        loop {
            let more: Vec<(String, String)> = calls
                .iter()
                .filter(|c| why.contains_key(&c.job))
                .filter_map(|c| {
                    let base = c.base.as_deref()?;
                    let job = job_of.get(base)?;
                    (!why.contains_key(*job)).then(|| {
                        (
                            job.to_string(),
                            format!("call {} continues from its call {base}", c.id),
                        )
                    })
                })
                .collect();
            if more.is_empty() {
                break;
            }
            why.extend(more);
        }
        Ok(Needs { defs, recipes, why })
    }

    /// Remove the history of `jobs`, none of which is needed: their rows in the system
    /// tables, and the op and recipe versions only they recorded that are not current.
    async fn remove(&self, tables: &Tables, catalog: &Catalog, jobs: &[String]) -> Result<()> {
        for chunk in jobs.chunks(500) {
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
        let gone: BTreeSet<&str> = jobs.iter().map(String::as_str).collect();
        let ops = catalog.ops().await?;
        let current = self.defs.ops_current(&ops);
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
        let latest = latest_recipes(&self.recipes);
        let recipes: Vec<(String, String, String)> = self
            .recipes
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
        for job in jobs {
            catalog.mark_collected(job).await?;
        }
        catalog.forget_jobs(jobs).await
    }
}

fn latest_recipes(recipes: &[RecipeRow]) -> BTreeMap<(&str, &str), &RecipeRow> {
    let mut latest: BTreeMap<(&str, &str), &RecipeRow> = BTreeMap::new();
    for r in recipes {
        let k = (r.table_name.as_str(), r.column.as_str());
        if latest.get(&k).is_none_or(|l| l.defined <= r.defined) {
            latest.insert(k, r);
        }
    }
    latest
}

/// Remove the history of `ended` (jobs retention collected) that nothing kept needs;
/// returns the jobs removed.
pub(crate) async fn forget(
    tables: &Tables,
    catalog: &Catalog,
    names: &[String],
    ended: BTreeSet<String>,
) -> Result<Vec<String>> {
    if ended.is_empty() {
        return Ok(Vec::new());
    }
    let needs = Needs::of(tables, catalog, names, true).await?;
    let forgotten: Vec<String> = ended
        .into_iter()
        .filter(|j| !needs.why.contains_key(j))
        .collect();
    if !forgotten.is_empty() {
        needs.remove(tables, catalog, &forgotten).await?;
    }
    Ok(forgotten)
}

/// `p.drop(job)`: remove the job's history and the names it gave versions, so the versions
/// only it kept go at the next retention. Refused while it is queued or running, or while
/// something kept needs it. Returns the tables and caches it named versions of.
pub async fn drop_job(tables: &Tables, catalog: &Catalog, job: &str) -> Result<Vec<String>> {
    let Some(row) = catalog.job(job).await? else {
        return Err(Error::NotFound(format!(
            "p.drop({job:?}): no job of that id in fg.jobs"
        )));
    };
    if matches!(row.status.as_str(), "queued" | "running") {
        return Err(Error::Definition(format!(
            "p.drop({job:?}): the job is {}; cancel it first",
            row.status
        )));
    }
    let names = crate::cache::gc::dataset_names(catalog).await?;
    let needs = Needs::of(tables, catalog, &names, false).await?;
    if let Some(why) = needs.why.get(job) {
        return Err(Error::Definition(format!(
            "p.drop({job:?}): {why}; drop that, or give it another definition and run it, first"
        )));
    }
    let calls: BTreeSet<String> = catalog
        .calls()
        .await?
        .into_iter()
        .filter(|c| c.job == job)
        .map(|c| c.id)
        .collect();
    let mut named = Vec::new();
    for name in &names {
        let Some(ds) = tables.latest(name).await? else {
            continue;
        };
        let mut any = false;
        for (tag, _) in ds.tags().list().await.map_err(lerr)? {
            if tag == job || calls.contains(&tag) {
                ds.tags().delete(&tag).await.map_err(lerr)?;
                any = true;
            }
        }
        if any {
            named.push(name.clone());
        }
    }
    needs.remove(tables, catalog, &[job.to_string()]).await?;
    Ok(named)
}

/// `fg project rm`: every table, cache, blob and record of the project, refused while a
/// job is queued or running.
pub async fn remove_project(tables: &Tables, catalog: &Catalog, project: &str) -> Result<()> {
    let others = catalog.others_in_store(tables.store().uri()).await?;
    if !others.is_empty() {
        if catalog.tables().await?.is_empty() && catalog.jobs().await?.is_empty() {
            catalog.forget_project().await?;
        }
        return Err(Error::NotFound(format!(
            "fg project rm {project}: the store {} is the store of {}, not of {project}",
            tables.store().uri(),
            others.join(", ")
        )));
    }
    let active: Vec<String> = catalog
        .jobs()
        .await?
        .into_iter()
        .filter(|j| matches!(j.status.as_str(), "queued" | "running"))
        .map(|j| j.id)
        .collect();
    if !active.is_empty() {
        return Err(Error::Definition(format!(
            "fg project rm {project}: {} {} queued or running; cancel first",
            active.join(", "),
            if active.len() == 1 { "is" } else { "are" }
        )));
    }
    let mut placed = Vec::new();
    for t in catalog.tables().await? {
        placed.push((t.name.clone(), format!("tables/{}.lance", t.name)));
    }
    for o in catalog.ops().await? {
        placed.push((
            format!("cache:{}", o.name),
            format!("cache/{}.lance", o.name),
        ));
    }
    for (name, rel) in placed {
        if let Some(s) = tables.store_of(&name)? {
            s.delete_tree(&rel).await?;
        }
    }
    catalog.forget_project().await?;
    tables.store().delete_tree("").await
}
