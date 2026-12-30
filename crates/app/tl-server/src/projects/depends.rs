//! How projects depend on each other, and what the new code of one would change in the others.
use std::time::Duration;

use futures::{FutureExt, StreamExt, stream};
use serde_json::{Value, json};
use tl_api::{Permission, Source};
use tl_core::{Error, Map, Result, Set};
use tl_run::Preview;
use tl_types::TargetKey;
use tokio::time::{Instant, timeout_at};

use super::{PARALLEL, branch, each, told};
use crate::auth::Ask;
use crate::neighbours::{Seen, Slot};
use crate::server::Server;
use crate::source::{Dependency, DependencyKind, Lag};

/// Projects that are planned at once. Each compiles its own code and that of its dependency.
const PLANNED: usize = 2;
/// Clients give up on an answer after a minute.
const DEADLINE: Duration = Duration::from_secs(45);

type Pins<'a> = Vec<(&'a Seen, Result<Vec<Dependency>>)>;

async fn pins_of(server: &Server, seen: &Seen, visible: &Set<String>) -> Result<Vec<Dependency>> {
    if let Slot::Listed(listed) = &seen.slot {
        // Whoever may enter no branch of it learns nothing about its code.
        let usual = seen.access.scope().enters(seen.slot.branch());
        if !usual && branch(&*server.look(seen).await?).await?.is_none() {
            return Ok(Vec::new());
        }
        return listed.host.dependencies(visible).await;
    }
    let entry = server.look(seen).await?;
    match branch(&entry).await? {
        Some(branch) => entry.project.sources.dependencies(&branch, visible).await,
        None => Ok(Vec::new()),
    }
}

/// Each project with its dependencies. Those on projects that the caller may not see say nothing about these.
async fn pins<'a>(server: &Server, entries: &'a [Seen]) -> Pins<'a> {
    let visible: Set<String> = entries.iter().map(|seen| seen.slot.name().to_owned()).collect();
    let found = each(entries, PARALLEL, |seen| pins_of(server, seen, &visible)).await;
    let shown = found.into_iter().map(|found| {
        let mut found = found?;
        for pin in
            found.iter_mut().filter(|pin| pin.project.as_ref().is_some_and(|name| !visible.contains(name)))
        {
            (pin.project, pin.kind, pin.lag) = (None, DependencyKind::Git, Lag::Unknown);
            (pin.newer, pin.runs) = (None, Vec::new());
        }
        Ok(found)
    });
    entries.iter().zip(shown).collect()
}

/// How many pins are behind, or nothing if that is unknown.
fn behind(pins: &[Dependency]) -> Option<usize> {
    let pinned = || pins.iter().filter(|pin| pin.kind != DependencyKind::Dev);
    let old = pinned().filter(|pin| matches!(pin.lag, Lag::Behind | Lag::Diverged)).count();
    (old > 0 || pinned().all(|pin| pin.lag != Lag::Unknown)).then_some(old)
}

pub(super) async fn dependencies(server: &Server, entries: &[Seen]) -> Value {
    let pins = pins(server, entries).await;
    let used = |name: &str| {
        let uses = |pin: &Dependency| pin.project.as_deref() == Some(name);
        pins.iter().filter(|(_, pins)| pins.as_ref().is_ok_and(|pins| pins.iter().any(uses))).count()
    };
    let projects = pins.iter().map(|(seen, pins)| {
        let (deps, behind) = pins.as_ref().map_or((0, None), |pins| (pins.len(), behind(pins)));
        json!({"name": seen.slot.name(), "deps": deps, "behind": behind, "used_by": used(seen.slot.name()),
            "error": pins.as_ref().err().map(|error| told(server, error))})
    });
    let edges = pins.iter().flat_map(|(seen, pins)| {
        pins.iter().flatten().map(|pin| {
            let sha = Some(&pin.sha).filter(|sha| !sha.is_empty());
            json!({"from": seen.slot.name(), "to": pin.project, "alias": pin.alias, "git": pin.git,
                "rev": pin.rev, "sha": sha, "kind": pin.kind, "store": pin.store, "lag": pin.lag,
                "newer": pin.newer, "runs": pin.runs})
        })
    });
    json!({"projects": projects.collect::<Vec<_>>(), "edges": edges.collect::<Vec<_>>()})
}

/// What the current code of `upstream` would recompute in the projects that use it. One that cannot be planned
/// says why.
pub(super) async fn impact(server: &Server, entries: &[Seen], upstream: &str) -> Result<Value> {
    let missing = || Error::NotFound(format!("no project {upstream}"));
    let changed = entries.iter().find(|seen| seen.slot.name() == upstream).ok_or_else(missing)?;
    let deadline = Instant::now() + DEADLINE;
    let late = || Error::NotFound("Impact ran out of time; plan this project on its own page".into());
    let read = async {
        let entry = server.look(changed).await?;
        let unborn = || Error::NotFound(format!("this token opens no branch of {upstream} yet"));
        let branch = branch(&entry).await?.ok_or_else(unborn)?;
        Ok((
            entry.project.sources.freeze(&branch, &Source::Current, &Map::new()).await?.preview,
            pins(server, entries).await,
        ))
    };
    let (new, pins) = timeout_at(deadline, read).await.map_err(|_| late()).flatten()?;
    let (mut consumers, mut unread) = (Vec::new(), Vec::new());
    for (seen, pins) in pins.into_iter().filter(|(seen, _)| seen.slot.name() != upstream) {
        match pins {
            Ok(pins) => {
                let uses = pins.into_iter().filter(|pin| pin.project.as_deref() == Some(upstream));
                let aliases: Vec<_> = uses.map(|pin| pin.alias).collect();
                if !aliases.is_empty() {
                    consumers.push((seen, aliases));
                }
            }
            // It may be one of them, and nobody can tell.
            Err(error) => unread.push(json!({ "project": seen.slot.name(), "aliases": [],
                "error": told(server, &error) })),
        }
    }
    let planned = stream::iter(consumers.into_iter().map(|(seen, aliases)| {
        let new = &new;
        async move {
            let mut item = json!({ "project": seen.slot.name(), "aliases": aliases });
            let planned = timeout_at(deadline, plans(server, seen, &aliases, upstream, new)).await;
            match planned.map_err(|_| late()).flatten() {
                Ok(plans) => item["plans"] = plans.into(),
                Err(error) => item["error"] = told(server, &error).into(),
            }
            item
        }
    }));
    // The compiler cannot tell that the closure is `Send` once this is part of a larger future.
    let mut projects: Vec<_> = planned.buffered(PLANNED).collect().boxed().await;
    projects.extend(unread);
    Ok(json!({ "upstream": upstream, "projects": projects }))
}

/// A plan for each file of a project whose tables the branch has: only those can be recomputed.
async fn plans(
    server: &Server,
    seen: &Seen,
    aliases: &[String],
    upstream: &str,
    new: &Preview,
) -> Result<Vec<Value>> {
    let entry = server.look(seen).await?;
    // Another version of a dependency is new code.
    let caller = entry.allow(&Ask::Whole(&[Permission::Read, Permission::Code]))?;
    let project = &entry.project;
    let Some(branch) = branch(&entry).await? else { return Ok(Vec::new()) };
    let frozen = project.sources.against(&branch, aliases, upstream, new).await?;
    let stored = match project.engine.tables(&caller, &branch).await {
        // A branch without a version has nothing to recompute.
        Err(Error::NotFound(_)) => return Ok(Vec::new()),
        stored => stored?,
    };
    let names = &frozen.compilation.names;
    let mut files: Map<&str, Set<TargetKey>> = Map::new();
    for name in names.tables.keys().filter(|name| stored.contains_key(*name)) {
        let inputs = names.target(name).into_iter().flatten();
        let file = name.split(':').next().unwrap_or(name);
        files.entry(file).or_default().extend(inputs.map(|input| TargetKey::from(input.target())));
    }
    let mut plans = Vec::new();
    for (file, targets) in files.into_iter().filter(|(_, targets)| !targets.is_empty()) {
        let targets: Vec<_> = targets.into_iter().collect();
        let plan = project.engine.plan(&caller, &frozen.compilation, &branch, &targets, None).await;
        plans.push(match plan {
            Ok(plan) => json!({ "file": file, "summary": plan.summary }),
            Err(error) => json!({ "file": file, "error": told(server, &error) }),
        });
    }
    Ok(plans)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_pin_hides_no_old_one() {
        let pin = |kind, lag| Dependency { kind, lag, ..Dependency::default() };
        use DependencyKind::{Dev, Pin};
        assert_eq!(behind(&[]), Some(0));
        assert_eq!(behind(&[pin(Pin, Lag::Current), pin(Dev, Lag::Unknown)]), Some(0));
        assert_eq!(behind(&[pin(Pin, Lag::Unknown)]), None);
        assert_eq!(behind(&[pin(Pin, Lag::Unknown), pin(Pin, Lag::Diverged)]), Some(1));
    }
}
