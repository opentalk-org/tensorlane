//! What spans projects: their list, a search, and how they depend on each other. Whoever has no token sees the
//! same as somebody without projects.
mod depends;
mod listing;
mod search;

use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, StreamExt, future::BoxFuture, stream};
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tl_api::Permission;
use tl_core::{Error, Result, invalid};

use crate::auth::{Entry, Refusal};
use crate::http::{Answer, Body, drain, finish, line, read};
use crate::listen::Way;
use crate::neighbours::Seen;
use crate::server::Server;

pub(crate) use search::Codes;

const LIST: &str = "/v1/projects";
const CREATE: &str = "/v1/projects/create";
const SEARCH: &str = "/v1/projects/search";
const DEPENDENCIES: &str = "/v1/projects/dependencies";
const IMPACT: &str = "/v1/projects/impact";
const MAX_BODY: usize = 64 << 10;
const PARALLEL: usize = 4;
/// Projects of one request whose checkouts are looked at for changes.
const FINGERPRINTS: usize = 1000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    /// Projects for which the sender knows a plan, and wants to know whether it is still current.
    #[serde(default)]
    fingerprints: Vec<String>,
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

fn missing(path: &str) -> Error {
    Error::NotFound(format!("no such route: {path}"))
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
    if ![LIST, CREATE, SEARCH, DEPENDENCIES, IMPACT].contains(&path) {
        drain(body).await;
        return Err(missing(path).into());
    }
    let known = match server.identify(&parts.headers, way).await {
        Ok(Some(credential)) => server.admit(&credential).map(|()| Some(credential)),
        other => other,
    };
    let refused = match known {
        Ok(_) if parts.method != Method::POST => Some(invalid("expected POST")),
        Err(error) => Some(error),
        Ok(Some(credential)) => {
            let body = read(body, MAX_BODY).await?;
            if path == CREATE {
                return server.create(&credential, &body).await;
            }
            // An empty search finds nothing, wherever it looks.
            let looks = path != SEARCH || !parse::<Search>(&body)?.query.trim().is_empty();
            let failed = if looks { server.discover(&credential).await? } else { Vec::new() };
            let mut found = answer(server, &server.seen(&credential, Permission::Read), path, &body).await?;
            if path == LIST {
                if let Some(list) = found["projects"].as_array_mut() {
                    list.extend(failed);
                }
                if server.creates(&credential) {
                    found["create"] = true.into();
                }
            }
            return said(&found).await;
        }
        Ok(None) if path == CREATE => {
            drain(body).await;
            return Err(Refusal::Unknown);
        }
        Ok(None) => None,
    };
    // Whatever a stranger asks, there is nothing to find.
    drain(body).await;
    match refused {
        Some(error) => Err(error.into()),
        None => said(&answer(server, &[], path, &Bytes::new()).await?).await,
    }
}

async fn answer(server: &Server, entries: &[Seen], path: &str, body: &Bytes) -> Result<Value> {
    Ok(match path {
        LIST => {
            let asked = parse::<Listing>(body)?.fingerprints;
            if asked.len() > FINGERPRINTS {
                return Err(invalid(format!("up to {FINGERPRINTS} fingerprints at once")));
            }
            let list = each(entries, PARALLEL, |seen| listing::item(server, seen, &asked)).await;
            json!({ "projects": list })
        }
        SEARCH => search::search(server, entries, &parse::<Search>(body)?.query).await,
        DEPENDENCIES => {
            parse::<Dependencies>(body)?;
            depends::dependencies(server, entries).await
        }
        IMPACT => depends::impact(server, entries, &parse::<Impact>(body)?.project).await?,
        _ => return Err(missing(path)),
    })
}

async fn said(found: &Value) -> std::result::Result<Response<Body>, Refusal> {
    Ok(finish(Answer::complete(line(found)?)).await?)
}

/// Why something of a project failed. On a server for others it may name files of that.
fn told(server: &Server, error: &Error) -> String {
    if server.visitors.is_some() { error.to_string() } else { "this project cannot be read".into() }
}

/// Ask every project, a few at a time, and keep their order.
fn each<'a, T: Send + 'a, F: Future<Output = T> + Send + 'a>(
    entries: &'a [Seen],
    parallel: usize,
    ask: impl Fn(&'a Seen) -> F + Send + 'a,
) -> BoxFuture<'a, Vec<T>> {
    // The compiler cannot tell that the closure is `Send` once this is part of a larger future.
    stream::iter(entries.iter().map(ask)).buffered(parallel).collect().boxed()
}

/// The usual branch of a project, or the first one that the caller may enter. `None` if there is no such branch yet.
async fn branch(entry: &Entry) -> Result<Option<String>> {
    let (project, scope) = (&entry.project, entry.access.scope());
    if scope.enters(&project.branch) {
        return Ok(Some(project.branch.clone()));
    }
    let first = project.engine.branches(&entry.caller(scope)).await?.into_iter().next();
    Ok(first.map(|branch| branch.name))
}
