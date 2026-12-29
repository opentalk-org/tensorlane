//! What spans projects: their list, a search, and how they depend on each other. Whoever has no token sees the
//! same as somebody without projects.
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream};
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tl_api::{Permission, Source};
use tl_core::{Error, Map, Result, Set, invalid};

use crate::auth::{Entry, Refusal};
use crate::http::{Answer, Body, drain, finish, line, read};
use crate::listen::Way;
use crate::neighbours::Seen;
use crate::server::Server;
use crate::source::{Dependency, Frozen};

const MAX_BODY: usize = 64 << 10;
const PARALLEL: usize = 4;
const RESULTS: usize = 50;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    /// Of an earlier build, whose clients still send it.
    #[serde(default, rename = "fingerprints")]
    _fingerprints: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    #[serde(default)]
    query: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Dependencies {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Impact {
    #[serde(default)]
    project: String,
}

fn parse<T: DeserializeOwned>(body: &Bytes) -> Result<T> {
    let body: &[u8] = if body.is_empty() { b"{}" } else { body };
    serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))
}

pub(crate) async fn serve(
    server: &Arc<Server>,
    request: Request<Incoming>,
    path: &str,
) -> std::result::Result<Response<Body>, Refusal> {
    let way = Way::of(&request);
    let (parts, body) = request.into_parts();
    let known = match server.identify(&parts.headers, way).await {
        Ok(Some(credential)) => server.admit(&credential).map(|()| Some(credential)),
        other => other,
    };
    let refused = match known {
        Ok(_) if parts.method != Method::POST => Some(invalid("expected POST")),
        Err(error) => Some(error),
        Ok(Some(credential)) => {
            let body = read(body, MAX_BODY).await?;
            return answer(server, &server.seen(&credential, Permission::Read), path, &body).await;
        }
        Ok(None) => None,
    };
    // Whatever a stranger asks, there is nothing to find.
    drain(body).await;
    match refused {
        Some(error) => Err(error.into()),
        None => answer(server, &[], path, &Bytes::new()).await,
    }
}

async fn answer(
    server: &Server,
    entries: &[Seen],
    path: &str,
    body: &Bytes,
) -> std::result::Result<Response<Body>, Refusal> {
    let found = match path {
        "/v1/projects" => {
            parse::<Listing>(body)?;
            json!({ "projects": each(entries, |seen| summary(server, seen)).await })
        }
        "/v1/projects/search" => search(server, entries, &parse::<Search>(body)?.query).await,
        "/v1/projects/dependencies" => {
            parse::<Dependencies>(body)?;
            dependencies(server, entries).await
        }
        "/v1/projects/impact" => impact(server, entries, &parse::<Impact>(body)?.project).await?,
        _ => return Err(Error::NotFound(format!("no such route: {path}")).into()),
    };
    Ok(finish(Answer::complete(line(&found)?)).await?)
}

/// Ask every project, a few at a time, and keep their order.
fn each<'a, T: Send + 'a, F: Future<Output = T> + Send + 'a>(
    entries: &'a [Seen],
    ask: impl Fn(&'a Seen) -> F + Send + 'a,
) -> BoxFuture<'a, Vec<T>> {
    // The compiler cannot tell that the closure is `Send` once this is part of a larger future.
    stream::iter(entries.iter().map(ask)).buffered(PARALLEL).collect().boxed()
}

async fn summary(server: &Server, seen: &Seen) -> Value {
    let (name, branch) = (seen.slot.name(), seen.slot.branch());
    let mut item = json!({ "name": name, "branch": branch, "state": "open" });
    let branches = async {
        let entry = server.look(seen).await?;
        entry.project.engine.branches(&entry.caller(entry.access.scope())).await
    };
    // A project whose store does not answer still has a name.
    if let Ok(branches) = branches.await {
        let updated = branches.iter().map(|branch| branch.updated_at).max();
        item["summary"] = json!({ "branches": branches.len(), "updated_at": updated, "run": null });
    }
    item
}

/// The usual branch of a project, or the first one that the caller may enter.
async fn branch(entry: &Entry) -> Result<String> {
    let (project, scope) = (&entry.project, entry.access.scope());
    if scope.enters(&project.branch) {
        return Ok(project.branch.clone());
    }
    let first = project.engine.branches(&entry.caller(scope)).await?.into_iter().next();
    first.map(|branch| branch.name).ok_or_else(|| Error::NotFound("this token opens no branch yet".into()))
}

async fn code(server: &Server, seen: &Seen) -> Result<Frozen> {
    let entry = server.look(seen).await?;
    entry.project.sources.freeze(&branch(&entry).await?, &Source::Current, &Map::new()).await
}

/// How well a name fits, or `None`. `key` and `query` are lowercase.
fn score(key: &str, path: &str, query: &str, kind: &str) -> Option<u32> {
    let last = key.rsplit('.').next().unwrap_or(key);
    let fit = match () {
        () if last == query || key == query => 400,
        () if last.starts_with(query) => 300,
        () if key.contains(query) => 200,
        () if path.to_lowercase().contains(query) => 50,
        () => return None,
    };
    let kind = match kind {
        "table" => 30,
        "op" => 20,
        _ => 0,
    };
    Some(fit + kind)
}

/// Hits in the code of one project, with their score and the length of what was found.
fn hits(seen: &Seen, frozen: &Frozen, query: &str) -> Vec<(u32, usize, Value)> {
    let (names, scope) = (&frozen.compilation.names, seen.access.scope());
    let mut hits = Vec::new();
    let mut note = |kind: &str, key: String, name: &str, table: Option<&str>, of: &str| {
        let (path, line) = match names.definitions.get(of) {
            Some((path, line)) => (path.as_str(), Some(*line)),
            None => (of.split(':').next().unwrap_or_default(), None),
        };
        if let Some(score) = score(&key, path, query, kind) {
            let hit = json!({"project": seen.slot.name(), "kind": kind, "name": name, "table": table,
                "path": path, "line": line});
            hits.push((score, key.len(), hit));
        }
    };
    let short = |name: &str| name.split_once(':').map_or(name, |(_, name)| name).to_lowercase();
    for (name, table) in names.tables.iter().filter(|(name, _)| scope.sees(name)) {
        // Every file that imports a table has a name for it. Only the first one counts.
        let imported =
            names.definitions.get(name).is_some_and(|(file, _)| !name.starts_with(&format!("{file}:")));
        if imported || names.unresolved.contains(name) {
            continue;
        }
        note("table", short(name), name, None, name);
        for field in &table.schema {
            note(
                "column",
                format!("{}.{}", short(name), field.name.to_lowercase()),
                &field.name,
                Some(name),
                name,
            );
        }
    }
    // The code of functions names tables that a limited token may not know.
    if scope.reads_all() {
        for name in names.ops.keys() {
            note("op", short(name), name, None, name);
        }
    }
    hits
}

async fn search(server: &Server, entries: &[Seen], query: &str) -> Value {
    let query = query.trim().to_lowercase();
    let (mut found, mut failed) = (Vec::new(), Vec::new());
    for (seen, frozen) in entries.iter().zip(each(entries, |seen| code(server, seen)).await) {
        match frozen {
            Ok(frozen) if !query.is_empty() => found.extend(hits(seen, &frozen, &query)),
            Ok(_) => {}
            Err(error) => failed.push(json!({"project": seen.slot.name(), "error": error.to_string()})),
        }
    }
    found.sort_by_key(|(score, length, _)| (std::cmp::Reverse(*score), *length));
    let matches = found.len();
    let results: Vec<_> = found.into_iter().take(RESULTS).map(|(.., hit)| hit).collect();
    json!({"results": results, "matches": matches, "pending": 0, "failed": failed, "projects": entries.len()})
}

/// Each project with its dependencies. Those on projects that the caller may not see do not name them.
async fn pins<'a>(server: &Server, entries: &'a [Seen]) -> Vec<(&'a Seen, Result<Vec<Dependency>>)> {
    let mut found = Vec::new();
    for (seen, frozen) in entries.iter().zip(each(entries, |seen| code(server, seen)).await) {
        let dependencies = frozen.map(|frozen| {
            let mut dependencies = frozen.dependencies;
            for dependency in &mut dependencies {
                dependency.project.take_if(|name| !entries.iter().any(|seen| seen.slot.name() == name));
            }
            dependencies
        });
        found.push((seen, dependencies));
    }
    found
}

async fn dependencies(server: &Server, entries: &[Seen]) -> Value {
    let pins = pins(server, entries).await;
    let used = |name: &str| {
        let uses = |dependency: &Dependency| dependency.project.as_deref() == Some(name);
        pins.iter().filter(|(_, pins)| pins.as_ref().is_ok_and(|pins| pins.iter().any(uses))).count()
    };
    let projects = pins.iter().map(|(seen, pins)| {
        json!({"name": seen.slot.name(), "deps": pins.as_ref().map_or(0, Vec::len), "behind": null,
            "used_by": used(seen.slot.name()), "error": pins.as_ref().err().map(ToString::to_string)})
    });
    let edges = pins.iter().flat_map(|(seen, pins)| {
        // Only a Git host could say how far a pin is behind.
        pins.iter().flatten().map(|pin| {
            json!({"from": seen.slot.name(), "to": pin.project, "alias": pin.alias, "git": pin.git,
                "rev": pin.rev, "sha": pin.sha, "kind": "git", "store": null, "lag": null, "newer": null,
                "runs": []})
        })
    });
    json!({"projects": projects.collect::<Vec<_>>(), "edges": edges.collect::<Vec<_>>()})
}

/// What the current code of `upstream` would recompute in the projects that use it.
async fn impact(server: &Server, entries: &[Seen], upstream: &str) -> Result<Value> {
    let missing = || Error::NotFound(format!("no project {upstream}"));
    let changed = entries.iter().find(|seen| seen.slot.name() == upstream).ok_or_else(missing)?;
    let new = code(server, changed).await?.preview;
    let mut projects = Vec::new();
    for (seen, pins) in pins(server, entries).await {
        let uses = pins.iter().flatten().filter(|pin| pin.project.as_deref() == Some(upstream));
        let aliases: Vec<_> = uses.map(|pin| pin.alias.clone()).collect();
        if aliases.is_empty() {
            continue;
        }
        let mut item = json!({ "project": seen.slot.name(), "aliases": aliases });
        let overrides = aliases.into_iter().map(|alias| (alias, new.clone())).collect();
        match plans(server, seen, overrides).await {
            Ok(plans) => item["plans"] = plans,
            Err(error) => item["error"] = error.to_string().into(),
        }
        projects.push(item);
    }
    Ok(json!({ "upstream": upstream, "projects": projects }))
}

async fn plans(server: &Server, seen: &Seen, overrides: Map<String, tl_run::Preview>) -> Result<Value> {
    let entry = server.look(seen).await?;
    // Another version of a dependency is new code.
    let caller = entry.allow(&crate::auth::Ask::Whole(&[Permission::Read, Permission::Code]))?;
    let (project, branch) = (&entry.project, branch(&entry).await?);
    let (frozen, stored) = tokio::try_join!(
        project.sources.freeze(&branch, &Source::Current, &overrides),
        project.engine.tables(&caller, &branch)
    )?;
    let names = &frozen.compilation.names;
    // Only what the branch has can be recomputed.
    let tables = names.tables.keys().filter(|name| stored.contains_key(*name));
    let inputs = tables.filter_map(|name| names.target(name)).flatten();
    let targets: Set<_> = inputs.map(|input| tl_types::TargetKey::from(input.target())).collect();
    let targets: Vec<_> = targets.into_iter().collect();
    if targets.is_empty() {
        return Ok(json!([]));
    }
    let plan = project.engine.plan(&caller, &frozen.compilation, &branch, &targets, None).await?;
    Ok(json!([plan.summary]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_names_come_first() {
        let of = |key, kind| score(key, "flow.tlane", "clips", kind);
        assert_eq!(of("clips", "table"), Some(430));
        assert_eq!(of("data.clips", "column"), Some(400));
        assert_eq!(of("clips_old", "op"), Some(320));
        assert_eq!(of("my_clips", "column"), Some(200));
        assert_eq!(of("other", "table"), None);
        assert_eq!(score("other", "clips.tlane", "clips", "table"), Some(80));
    }
}
