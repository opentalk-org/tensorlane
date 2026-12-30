//! `/screen/`: the open tabs of the Workbench, for `tl ui tabs|state|show`. Everything here needs a token, or a
//! visitor of this machine where those may enter without one.
mod client;
mod pages;
mod state;

use std::time::Duration;

use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use serde::de::DeserializeOwned;
use serde_json::json;
use tl_api::Permission;
use tl_core::{Error, Result, Set, invalid};

pub(crate) use state::Screen;

use crate::http::{self, Body};
use crate::listen::Way;
use crate::registry::Credential;
use crate::server::Server;

pub(crate) const PREFIX: &str = "/screen/";
/// An idle poll answers before a proxy ends it.
const POLL: Duration = Duration::from_secs(25);
const MAX_BODY: usize = 4 << 20;

fn refuse(status: u16, message: &str) -> Response<Body> {
    http::json(status, &json!({ "error": message }))
}

fn parse<T: DeserializeOwned>(body: &[u8]) -> Result<T> {
    serde_json::from_slice(body).map_err(|error| invalid(error.to_string()))
}

/// Projects that somebody may see, or whose tabs they may see and move.
fn projects(server: &Server, credential: &Credential, permission: Permission) -> Set<String> {
    server.seen(credential, permission).into_iter().map(|seen| seen.slot.name().to_owned()).collect()
}

pub(crate) async fn serve(server: &Server, request: Request<Incoming>) -> Response<Body> {
    let refusal = match server.identify(request.headers(), Way::of(&request)).await {
        Ok(Some(credential)) if credential.objects.is_none() => match server.admit(&credential) {
            Ok(()) => return answer(server, credential, request).await,
            Err(error) => refuse(429, &error.to_string()),
        },
        Ok(_) => refuse(401, "open tabs are only shown to who may see the project"),
        Err(error) => refuse(403, &error.to_string()),
    };
    http::drain(request.into_body()).await;
    refusal
}

async fn answer(server: &Server, credential: Credential, request: Request<Incoming>) -> Response<Body> {
    let path = request.uri().path().strip_prefix(PREFIX).unwrap_or_default().to_owned();
    let (screen, seen) = (&server.screen, projects(server, &credential, Permission::Read));
    if request.method() == Method::GET {
        let id = path.strip_prefix("page/").and_then(|id| id.parse().ok());
        // Text, because only the sandboxed frame of the Workbench may render it.
        return match id.and_then(|id| screen.page(id, &credential.principal, &seen)) {
            Some(html) => http::plain(200, "text/plain; charset=utf-8", html),
            None => http::plain(404, "text/plain", "This page is no longer open. Show it again"),
        };
    }
    if request.method() != Method::POST {
        return refuse(405, "expected POST");
    }
    // A tab reports for itself. Seeing or moving others is another matter.
    let shown = projects(server, &credential, Permission::Screen);
    if matches!(path.as_str(), "tabs" | "ask" | "page") && shown.is_empty() {
        http::drain(request.into_body()).await;
        return refuse(403, "this needs the permission screen");
    }
    let host = request.headers().get("host").and_then(|host| host.to_str().ok()).map(str::to_owned);
    let principal = &credential.principal;
    let answer = async {
        let body = http::read(request.into_body(), MAX_BODY).await?;
        match path.as_str() {
            "report" => screen.report(parse(&body)?, &credential, &seen, host),
            "poll" => Ok(screen.poll(parse(&body)?, principal, &seen, POLL).await),
            "tabs" => Ok(screen.tabs(&credential, &shown)),
            "ask" => Ok(screen.ask(parse(&body)?, &credential, &shown).await),
            "page" => {
                let html = String::from_utf8(body.into()).map_err(|_| invalid("expected UTF-8 HTML"))?;
                Ok(json!({ "page": screen.keep(html, &credential, shown)? }))
            }
            _ => Err(Error::NotFound("no such route".into())),
        }
    };
    match answer.await {
        Ok(value) => http::json(200, &value),
        Err(error) => {
            let status = match &error {
                Error::RateLimited(_) => 429,
                Error::NotFound(_) => 404,
                Error::PermissionDenied(_) => 403,
                _ => 400,
            };
            refuse(status, &error.to_string())
        }
    }
}
