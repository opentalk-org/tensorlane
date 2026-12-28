//! The projects one Workbench window can switch between, each at
//! `/v1/<name>/`. A hosted listing names only projects the bearer may open.
use super::super::http::{self, Body, Refusal};
use super::{
    accept, bind, deps,
    forward::{self, Failure},
    page, streamed,
};
use crate::{
    hosted::Hosts,
    local::workbench::{Owners, Reached},
};
use http_body_util::{BodyExt, Limited};
use hyper::{Request, Response, body::Incoming};
use serde_json::{Value, json};
use std::{io::Write, net::SocketAddr, sync::Arc};
use tl_api::{Operation, Permission, ProgramChange, Reply};
use tl_coord::Project;
use tl_core::{Error, Result, invalid, runtime};
use tl_run::Caller;
use tl_storage::ObjectStore;

pub(crate) const ROUTE: &str = "/v1/projects";
/// Search names across the listed projects (local scans only).
const SEARCH: &str = "/v1/projects/search";
pub(super) const MAP: &str = "/v1/projects/dependencies";
pub(super) const IMPACT: &str = "/v1/projects/impact";

/// A project's name in a path. Local names are relative paths, so clients
/// encode `/` as `%2F`.
pub(crate) fn decode(raw: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(raw.len());
    let mut rest = raw.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        if first == b'%' {
            let hex = std::str::from_utf8(tail.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(hex, 16).ok()?);
            rest = &tail[2..];
        } else {
            bytes.push(first);
            rest = tail;
        }
    }
    String::from_utf8(bytes).ok().filter(|name| !name.is_empty())
}

/// Branches (first page), the latest branch update and the latest run on
/// the project's branch, read from an owner that is already open.
fn summary<S: ObjectStore + Clone + 'static>(
    owner: &Project<S>,
    caller: &Caller,
    branch: &str,
) -> Result<Value> {
    let page = owner.refs(caller)?.page()?.unwrap_or_default();
    let updated = page.iter().map(|b| b.updated_at).max();
    let run = match owner.observe(caller, branch, None) {
        Ok(run) => Some(json!(run.borrow().progress)),
        Err(tl_core::Error::NotFound(_)) => None,
        Err(error) => return Err(error),
    };
    Ok(json!({"branches": page.len(), "updated_at": updated, "run": run}))
}

/// The body of a call that spans projects, and its answer as every API call gives one.
async fn called<T: serde::de::DeserializeOwned, F: Future<Output = Result<Value>>>(
    request: Request<Incoming>,
    call: impl FnOnce(T) -> F,
) -> Response<Body> {
    let answer = async {
        if request.method() != "POST" {
            return Err(invalid("expected POST"));
        }
        let body = Limited::new(request.into_body(), 64 << 10).collect().await;
        let body = body.map_err(|_| invalid("a request may hold at most 64 KiB"))?.to_bytes();
        call(serde_json::from_slice(&body).map_err(|error| invalid(error.to_string()))?).await
    };
    match answer.await {
        Ok(value) => http::said(&value.to_string()),
        Err(error) => http::refuse(&error.into()),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Listing {
    #[serde(default)]
    fingerprints: Vec<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Search {
    query: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Dependencies {}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Impact {
    project: String,
}

/// An unknown or unauthorized bearer sees the same empty listing as an
/// authorized one with no projects, so names never leak.
pub(super) async fn hosted(hosts: &Hosts, request: Request<Incoming>) -> Response<Body> {
    let headers = request.headers().clone();
    let mut answer = if request.method() == "OPTIONS" {
        http::preflight()
    } else {
        called(request, |_: Listing| async { Ok(listed(hosts, &headers)) }).await
    };
    http::readable(&mut answer, headers.get("origin").cloned());
    answer
}

fn listed(hosts: &Hosts, headers: &hyper::HeaderMap) -> Value {
    let mut projects = Vec::new();
    for (name, host) in hosts {
        let Some(caller) = host.visitor(headers, &[Permission::Read]) else { continue };
        let owner = &host.project;
        let mut item = json!({"name": name, "branch": "main", "state": "open"});
        if let Some(removal) = host.removal.listing() {
            item["state"] = removal["state"].clone();
            item["removal"] = removal;
        } else if let Ok(summary) = summary(owner, &caller, "main") {
            item["summary"] = summary;
        }
        projects.push(item);
    }
    json!({ "projects": projects })
}

/// Serve the local multi-project Workbench and print its address.
pub(crate) async fn serve<A>(
    owners: &Owners,
    listen: SocketAddr,
    json: bool,
    announce: impl FnOnce(&str) -> A,
) -> Result<()> {
    let (listener, url) = bind(listen).await?;
    owners.apps.listen_on(listener.local_addr().map_err(runtime)?.ip());
    let _announced = announce(&url);
    let line = if json { json!({ "url": url }).to_string() } else { url };
    writeln!(std::io::stdout().lock(), "{line}").map_err(runtime)?;
    serve_on(owners, listener).await
}

pub(super) async fn serve_on(owners: &Owners, listener: tokio::net::TcpListener) -> Result<()> {
    let controls = |headers: &hyper::HeaderMap| owners.reaches(headers, Permission::Screen);
    accept(listener, &owners.visitors, controls, |request| async move {
        match super::super::http::route(request.uri().path()) {
            Some((project, _)) => Ok(api(owners, &project, request).await),
            None => local(owners, request).await,
        }
    })
    .await
}

/// What this window does for a project without its owner.
async fn beside(
    owners: &Owners,
    index: usize,
    name: &str,
    request: Request<Incoming>,
) -> Result<Response<Body>> {
    let (parts, body) = request.into_parts();
    let (operation, ..) = http::decode(name, &mut body.into_data_stream()).await?;
    owners.permits(index, &parts.headers, &operation)?;
    let reply = match operation {
        Operation::Remove(request) => Reply::Removal(owners.removal(index, &request).await?.map(Box::new)),
        Operation::Program(program) => {
            // Own or attach to the store first, or the app would start a private host for it.
            if program.change == ProgramChange::Start {
                owners.reach(index).await?;
            }
            let place = owners.place(index).ok_or_else(|| invalid("this project has no local store"))?;
            Reply::Program(owners.apps.run(place, program).await?)
        }
        _ => return Err(invalid("the project's owner does this")),
    };
    Ok(http::said(&serde_json::to_string(&reply).map_err(runtime)?))
}

/// One API request to a listed project, at whichever process owns it.
async fn api(owners: &Owners, project: &str, request: Request<Incoming>) -> Response<Body> {
    let Some(index) = owners.find(project) else {
        http::unread(request);
        return http::refuse(&Error::NotFound(format!("no project {project:?} here")).into());
    };
    let name = request.uri().path().rsplit('/').next().unwrap_or_default().to_owned();
    if request.method() == "POST" && matches!(&*name, "Program" | "Remove") {
        let origin = request.headers().get("origin").cloned();
        let mut answer =
            beside(owners, index, &name, request).await.unwrap_or_else(|error| http::refuse(&error.into()));
        http::readable(&mut answer, origin);
        return answer;
    }
    let mut request = Some(request);
    // A request that never reached a lost owner goes to its successor.
    for _ in 0..2 {
        let Some(sent) = request.take() else { break };
        match owners.reach(index).await {
            Ok(Reached::Owned(opened)) => {
                let (local, open) = (opened.local().clone(), (*owners.open).clone());
                let window = http::Window { local, project: project.to_owned(), open };
                return http::respond(Arc::new(window), sent, owners.stop.clone()).await;
            }
            Ok(Reached::Attached(owner)) => {
                let folder = owners.folder(index).unwrap_or_default();
                match forward::relay(&owner, folder, sent).await {
                    Ok(answer) => return answer,
                    Err((Failure::Unsent, unsent)) => {
                        owner.lost();
                        request = unsent.map(|request| *request);
                    }
                    Err((Failure::Sent(error), _)) => {
                        owner.lost();
                        return http::refuse(&error.into());
                    }
                }
            }
            Err(error) => {
                http::unread(sent);
                return http::refuse(&error.into());
            }
        }
    }
    http::refuse(&Refusal::Stopping)
}

/// The calls that span projects, and the page's own files.
async fn local(owners: &Owners, request: Request<Incoming>) -> hyper::http::Result<Response<Body>> {
    let reach = &owners.reaches(request.headers(), Permission::Read);
    Ok(match request.uri().path() {
        ROUTE => {
            called(request, |Listing { fingerprints }| async move {
                Ok(json!({ "projects": owners.list(&fingerprints, reach).await }))
            })
            .await
        }
        SEARCH => {
            called(request, |Search { query }| async move { Ok(owners.search(query, reach).await) }).await
        }
        MAP => called(request, |Dependencies {}| deps::dependencies(owners, reach)).await,
        IMPACT => called(request, |Impact { project }| deps::impact(owners, project, reach)).await,
        _ => {
            let mode = json!({"hosted": false, "branch": "main", "projects": true, "apps": true});
            streamed(page(&request, mode)?)
        }
    })
}

#[cfg(test)]
mod removal_tests;
#[cfg(test)]
mod tests {
    use super::decode;
    use crate::Ask;
    use tl_api::Permission;

    /// The listing and the `state` route admit with the same check: a token
    /// sees exactly the projects it can read, and nothing for a bad token.
    #[test]
    fn a_bearer_lists_only_the_projects_it_may_read() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("server.toml");
        let state = dir.path().join("state");
        let project = |name| format!("[project.{name}]\norg='test'\ndurability='local'\n");
        let config =
            format!("root={state:?}\nlisten='127.0.0.1:7750'\n{}{}", project("alpha"), project("beta"));
        std::fs::write(&file, config).unwrap();
        let registry = crate::identity::Config::read(&file).unwrap().registry().unwrap();
        let token = |name: &str| {
            let path = state.join("projects").join(name).join("bootstrap.token");
            let text: serde_json::Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            text["token"].as_str().unwrap().to_owned()
        };
        let listed = |bearer: &str| -> Vec<&str> {
            registry
                .iter()
                .filter(|(_, auth)| {
                    let access = auth.keys.present(bearer, None);
                    access.is_ok_and(|(_, access)| Ask::Whole(&[Permission::Read]).check(&access).is_ok())
                })
                .map(|(name, _)| name.as_str())
                .collect()
        };
        assert_eq!(listed(&token("alpha")), ["alpha"]);
        assert_eq!(listed(&token("beta")), ["beta"]);
        assert!(listed("not-a-token").is_empty());
        assert!(listed("").is_empty());
    }

    #[test]
    fn names_are_decoded_whole() {
        assert_eq!(decode("ml%2Fchurn"), Some("ml/churn".into()));
        for bad in ["", "bad%2", "%ZZ"] {
            assert_eq!(decode(bad), None);
        }
    }
}
