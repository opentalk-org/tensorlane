//! Routes of the API, and how requests become operations and answers.
mod answer;
mod repeat;
mod request;
mod rows;

use std::sync::Arc;

use hyper::body::Incoming;
use hyper::{HeaderMap, Method, Request, Response};
use tl_api::{About, Access, Permission};
use tl_core::{Error, invalid};

pub(crate) use answer::{Answer, Body, Lines, finish, json, line, lines, plain, readable, record, streamed};
pub(crate) use repeat::{Repeats, complete};
pub(crate) use request::{MAX_JSON, drain, read};

use crate::auth::{Ask, Entry, Refusal, foreign};
use crate::listen::Way;
use crate::neighbours::Slot;
use crate::ops::Task;
use crate::server::Server;
use crate::source::Admission;

/// A path after `/v1/`, with the project decoded.
fn split(path: &str) -> Option<(String, &str)> {
    let (project, rest) = path.strip_prefix("/v1/")?.split_once('/')?;
    let project = decode(project).filter(|name| !matches!(name.as_str(), "." | ".."))?;
    Some((project, rest))
}

/// A percent-encoded path segment. Text that is encoded twice stays encoded once.
pub(crate) fn decode(raw: &str) -> Option<String> {
    let (mut bytes, mut rest) = (Vec::with_capacity(raw.len()), raw.as_bytes());
    while let Some((&first, tail)) = rest.split_first() {
        if first == b'%' {
            let (code, after) = tail.split_at_checked(2)?;
            bytes.extend(crate::sealing::unhex(std::str::from_utf8(code).ok()?)?);
            rest = after;
        } else {
            bytes.push(first);
            rest = tail;
        }
    }
    String::from_utf8(bytes).ok().filter(|text| !text.is_empty())
}

/// The other way round.
pub(crate) fn encode(segment: &str) -> String {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte);
    let part = |byte: u8| if plain(byte) { char::from(byte).to_string() } else { format!("%{byte:02X}") };
    segment.bytes().map(part).collect()
}

/// Answer any request. Nothing that it returns names a project to somebody who may not read it.
pub(crate) async fn route(server: &Arc<Server>, request: Request<Incoming>) -> Response<Body> {
    let path = request.uri().path().to_owned();
    let origin = request.headers().get("origin").cloned();
    let api = path.starts_with("/v1/");
    // A link to a file has no token that names sites, so its own answer says who may read it.
    let file = split(&path).is_some_and(|(_, name)| name.starts_with("File/"));
    let open = api && (!file || request.method() == Method::OPTIONS);
    let mut response = match path.as_str() {
        "/health" => json(200, &serde_json::json!({ "status": "ok" })),
        "/version" => json(
            200,
            &serde_json::json!({ "version": env!("CARGO_PKG_VERSION"), "protocol": tl_api::PROTOCOL_VERSION }),
        ),
        _ if api && request.method() == Method::OPTIONS => answer::preflight(),
        _ if api => match serve(server, request, &path).await {
            Ok(response) => response,
            Err(refusal) => answer::refuse(&refusal),
        },
        _ if path.starts_with(crate::screen::PREFIX) => crate::screen::serve(server, request).await,
        _ => {
            let (parts, body) = request.into_parts();
            if parts.method != Method::GET {
                drain(body).await;
            }
            server.page(&Request::from_parts(parts, ()), &path).await
        }
    };
    if open && let Some(origin) = origin {
        answer::readable(&mut response, origin);
    }
    response
}

async fn serve(
    server: &Arc<Server>,
    request: Request<Incoming>,
    path: &str,
) -> Result<Response<Body>, Refusal> {
    let missing = || Error::NotFound(format!("no such route: {path}"));
    if path == "/v1/projects" || path.starts_with("/v1/projects/") {
        return crate::projects::serve(server, request, path).await;
    }
    let Some((project, name)) = split(path) else {
        drain(request.into_body()).await;
        return Err(missing().into());
    };
    let way = Way::of(&request);
    if name == "objects" {
        return crate::proxy::list(server, &project, request).await;
    }
    if let Some(key) = name.strip_prefix("objects/") {
        return crate::proxy::serve(server, &project, key, request).await;
    }
    if let Some(ticket) = name.strip_prefix("File/") {
        return crate::files::serve(server, &project, ticket, request).await;
    }
    let found = match server.find(&project, request.headers(), way).await {
        Ok(_) if request.method() != Method::POST => Err(invalid("expected POST").into()),
        found => found,
    };
    let (project, credential) = match found {
        Ok((Slot::Open(project), credential)) => (project, credential),
        Ok((Slot::Listed(listed), credential)) if matches!(name, "Program" | "Remove") => {
            let (operation, ..) =
                request::operation(name, request.into_body(), &credential.access, |_| Ok(())).await?;
            return crate::neighbours::own(server, &listed, &credential, operation).await;
        }
        Ok((Slot::Listed(listed), credential)) => {
            return crate::neighbours::forward(server, &listed, &credential, name, request).await;
        }
        Err(refusal) => {
            drain(request.into_body()).await;
            return Err(refusal);
        }
    };
    // A removal waits for everybody who is in, so it is not one of them.
    let admitted = match (name != "Remove").then(|| server.enter(&project.name)).transpose() {
        Ok(admitted) => admitted.map(Arc::new),
        Err(error) => {
            drain(request.into_body()).await;
            return Err(error.into());
        }
    };
    let entry = Entry { project, principal: credential.principal, access: credential.access };
    let (parts, body) = request.into_parts();
    let key = match request::repeats(&parts.headers) {
        Ok(key) => key.map(str::to_owned),
        Err(error) => {
            drain(body).await;
            return Err(error.into());
        }
    };
    if name == "join" {
        let admission = match may_join(server, &entry.access, way) {
            Ok(admission) => admission,
            Err(error) => {
                drain(body).await;
                return Err(error.into());
            }
        };
        let body = read(body, MAX_JSON).await?;
        let join = if body.is_empty() { Join::default() } else { parse(&body)? };
        return Ok(json(200, &admission.welcome(&entry.project.name, join.peer.as_deref()).await?));
    }
    let address = address(server, &parts.headers, way.encrypted);
    let page = foreign(&parts.headers, way.encrypted, server.url.as_deref()).map(str::to_owned);
    let task = Task { server: server.clone(), entry, key, address, page, admitted };
    if !name.starts_with(|first: char| first.is_ascii_uppercase()) {
        let ask = crate::ops::needs(name).ok_or_else(missing);
        if let Err(error) = ask.and_then(|ask| task.entry.allow(&Ask::Whole(ask))) {
            drain(body).await;
            return Err(error.into());
        }
        let body = read(body, MAX_JSON).await?;
        return Ok(finish(task.command(name, &body).await?).await?);
    }
    if name == "Continue" {
        let body = read(body, MAX_JSON).await?;
        return Ok(finish(task.resume(&body).await?).await?);
    }
    if name == "Feed" {
        let body = read(body, MAX_JSON).await?;
        return Ok(finish(task.feed(&body).await?).await?);
    }
    let (operation, whole, rows) = request::operation(name, body, &task.entry.access, |bytes| {
        let limit = task.entry.access.limits.upload_bytes_per_min;
        server.meters.upload(&task.entry.principal, limit, bytes)
    })
    .await?;
    let about = Box::new(About::request(&operation));
    let arrow = parts.headers.get("accept").is_some_and(|accept| accept == answer::ARROW);
    let answered = async {
        let mut caller = task.entry.allow(&Ask::Operation(&operation))?;
        caller.once = task.key.as_ref().map(|key| task.once(&caller, key, name, &whole));
        let answer = task.answer(caller, operation, rows, arrow).await?;
        finish(answer).await
    };
    answered.await.map_err(|error| Refusal::Failed(error, about))
}

/// The body of a request to join.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    peer: Option<String>,
}

fn parse(body: &[u8]) -> tl_core::Result<Join> {
    serde_json::from_slice(body).map_err(|error| invalid(format!("join: {error}")))
}

/// Whether to let a worker in, or to the store. The answer has its private key, and it then sees everything that runs
/// in the project.
pub(crate) fn may_join<'a>(
    server: &'a Server,
    access: &Access,
    way: Way,
) -> tl_core::Result<&'a dyn Admission> {
    let missing = || Error::NotFound("this server has no cluster to join".into());
    let admission = server.admission.as_ref().ok_or_else(missing)?;
    Ask::Whole(&[Permission::Workers]).check(access)?;
    // A proxy in front of this server may have ended the TLS.
    let covered = server.url.as_ref().is_some_and(|url| url.starts_with("https://"));
    if !way.private && !covered {
        return Err(Error::PermissionDenied("a worker joins only over TLS or on this machine".into()));
    }
    Ok(&**admission)
}

/// Where the sender reached this server.
fn address(server: &Server, headers: &HeaderMap, encrypted: bool) -> String {
    let host = headers.get("host").and_then(|host| host.to_str().ok()).unwrap_or("localhost");
    let scheme = if encrypted { "https" } else { "http" };
    server.url.clone().unwrap_or_else(|| format!("{scheme}://{host}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_survive_their_encoding() {
        for name in ["a", "a/b", "ü %2F", "x+y~z"] {
            assert_eq!(decode(&encode(name)).as_deref(), Some(name));
        }
    }

    #[test]
    fn projects_are_decoded_once() {
        assert_eq!(split("/v1/a%2Fb/Plan"), Some(("a/b".into(), "Plan")));
        assert_eq!(split("/v1/a%252Fb/objects/x/y"), Some(("a%2Fb".into(), "objects/x/y")));
        for bad in [
            "/v1/a",
            "/v1//Plan",
            "/v1/%zz/Plan",
            "/v1/%f/Plan",
            "/v1/%ff/Plan",
            "/v1/../Plan",
            "/v1/%2e/Plan",
        ] {
            assert_eq!(split(bad), None, "{bad}");
        }
    }
}
