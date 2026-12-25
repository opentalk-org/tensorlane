//! The scan's dependency map and Impact, served beside the project listing.
//! Both name projects only by their listed folder; checkout paths come from
//! the scan, never from the browser.
use super::Reach;
use crate::local::workbench::Owners;
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use std::time::Duration;
use tl_coord::DependencyMap;
use tl_core::{Map, Result, runtime};
use tokio::time::{Instant, timeout_at};

/// Consumers planned at once. Each opens its own owner and compiles both
/// projects, so a small number keeps the Workbench responsive.
const CONCURRENCY: usize = 2;
/// The whole Impact answer must arrive before the 60 s connection limit.
const DEADLINE: Duration = Duration::from_secs(45);

/// Local Git reads only, off the async workers. Unchanged projects come
/// from the Workbench's cache without starting Git.
async fn scanned_map(owners: &Owners) -> Result<DependencyMap> {
    let (cache, scan) = (owners.dependencies.clone(), owners.scanned());
    tokio::task::spawn_blocking(move || cache.map(&scan)).await.map_err(runtime)
}

/// The overview's Dependencies column: `deps: {behind, count, used_by}` on
/// each listed project that declares or serves a dependency. `behind` is
/// null when some pin cannot be compared and none is known to be behind.
pub(crate) async fn annotate(owners: &Owners, items: &mut [Value]) -> Result<()> {
    let found = scanned_map(owners).await?;
    for item in items {
        let Some(project) = found.projects.iter().find(|p| item["name"] == p.name.as_str()) else { continue };
        if project.deps > 0 || project.used_by > 0 {
            item["deps"] = json!({"behind":project.behind,"count":project.deps,"used_by":project.used_by});
        }
    }
    Ok(())
}

pub(crate) async fn dependencies(owners: &Owners, reach: &Reach) -> Result<Value> {
    let mut found = scanned_map(owners).await?;
    found.projects.retain(|project| reach.has(&project.name));
    found.edges.retain(|edge| reach.has(&edge.from) && edge.to.as_ref().is_none_or(|to| reach.has(to)));
    Ok(found.json())
}

/// Plan every scanned consumer of `upstream` against its checkout, as if
/// each consumer's `[deps.override]` named it. Consumers that cannot be
/// opened, fail to plan or run out of time report why; the rest still answer.
pub(crate) async fn impact(owners: &Owners, project: String, reach: &Reach) -> Result<Value> {
    let scan = owners.scanned();
    let index = owners.find(&project).filter(|_| reach.has(&project));
    let index = index.ok_or_else(|| tl_core::Error::NotFound("unknown project".into()))?;
    let checkout = scan[index].root.clone();
    let found = scanned_map(owners).await?;
    // One plan per consumer, with every alias that pins this upstream.
    let mut consumers: Map<String, Vec<String>> = Map::new();
    for edge in found
        .edges
        .iter()
        .filter(|e| e.to.as_deref() == Some(&project) && e.from != project && reach.has(&e.from))
    {
        consumers.entry(edge.from.clone()).or_default().push(edge.alias.clone());
    }
    let deadline = Instant::now() + DEADLINE;
    let plans = stream::iter(consumers)
        .map(|(consumer, aliases)| {
            let checkout = checkout.clone();
            async move {
                let planned = timeout_at(deadline, async {
                    let index = owners
                        .find(&consumer)
                        .ok_or_else(|| tl_core::Error::NotFound("unknown project".into()))?;
                    let opened = owners.open(index).await?;
                    let checkouts = aliases.iter().map(|alias| (alias.clone(), checkout.clone())).collect();
                    let branch = owners.branch(index).to_owned();
                    opened.project().impact(&opened.caller(), branch, checkouts).await
                })
                .await;
                let mut item = json!({"project":consumer,"aliases":aliases});
                match planned {
                    Ok(Ok(mut answer)) => item["plans"] = answer["plans"].take(),
                    Ok(Err(error)) => item["error"] = json!(error.to_string()),
                    Err(_) => {
                        item["error"] = json!("Impact ran out of time; plan this project on its own page")
                    }
                }
                item
            }
        })
        .buffer_unordered(CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    Ok(json!({"upstream":project,"projects":plans}))
}

#[cfg(test)]
pub(in crate::session::ui) mod tests;
