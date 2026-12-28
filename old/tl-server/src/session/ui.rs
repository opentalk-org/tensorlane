//! A local grant lives only while the launcher holds its authenticated lane.
//! Dropping that stream drops all connections, including in-flight SQL.
pub(crate) mod apps;
mod assets;
mod assets_ext;
pub(crate) mod deps;
mod forward;
mod listener;
mod media;
pub(crate) mod projects;
mod reply;
mod screen;
#[cfg(test)]
pub(super) mod tests;
use super::http::{Local, Window};
use super::{Lane, Reply, Result, runtime, send};
use crate::hosted::Hosts;
use http_body_util::Full;
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use listener::{accept, bind};
pub use media::Media;
pub(crate) use reply::{HttpReply, reply};
use reply::{public, streamed};
use serde_json::json;
use std::{sync::Arc, time::Duration};
use tl_api::{Permission, Visitors};

/// The projects a request may see or control where one call spans them.
pub(crate) enum Reach {
    All,
    Only(tl_core::Set<String>),
}

impl Default for Reach {
    fn default() -> Self {
        Reach::Only(Default::default())
    }
}

impl Reach {
    pub(crate) fn has(&self, project: &str) -> bool {
        match self {
            Reach::All => true,
            Reach::Only(names) => names.contains(project),
        }
    }
}

/// One project's Workbench and API, until the launcher closes its lane.
pub(super) async fn serve(
    lane: &Lane,
    local: &Arc<Local>,
    listen: String,
    branch: String,
    visitors: Visitors,
) -> Result<()> {
    let open = visitors.access()?;
    let (listener, url) = bind(listen.parse().map_err(runtime)?).await?;
    send(lane, Reply::Ui(url)).await?;
    let window = Window { local: local.clone(), project: local.project.clone(), open: open.clone() };
    // Requests end with this future, which drops the sender.
    let (window, (_stop, stop)) = (Arc::new(window), tokio::sync::watch::channel(()));
    let mode = json!({"hosted": false, "branch": branch, "projects": false, "project": local.project});
    let (window, stop, mode) = (&window, &stop, &mode);
    let controls = |headers: &hyper::HeaderMap| {
        let allowed = local.caller(headers, crate::Ask::Whole(&[Permission::Screen]), &open).is_ok();
        if allowed { Reach::All } else { Reach::default() }
    };
    accept(listener, &visitors, controls, move |request| async move {
        if super::http::route(request.uri().path()).is_some() {
            return Ok(super::http::respond(window.clone(), request, stop.clone()).await);
        }
        page(&request, mode.clone()).map(streamed)
    })
    .await
}

pub(crate) async fn hosted(
    door: &Arc<super::http::Hosted>,
    socket: tl_net::Socket,
    stop: tokio::sync::watch::Receiver<()>,
) {
    let stop = &stop;
    let handler = service_fn(|req: Request<Incoming>| async move {
        if super::http::route(req.uri().path()).is_some() {
            return Ok::<_, hyper::http::Error>(super::http::respond(door.clone(), req, stop.clone()).await);
        }
        if req.uri().path() == projects::ROUTE {
            return Ok(projects::hosted(&door.hosts, req).await);
        }
        let answer = page(&req, json!({"hosted": true, "branch": "main", "projects": true}))?;
        Ok(streamed(admit_storage(answer, &door.hosts)))
    });
    // A page's calls share one connection, and a subscription keeps it.
    let connection = http1::Builder::new()
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(Duration::from_secs(60))
        .serve_connection(TokioIo::new(socket), handler);
    let _ = connection.await;
}

/// Let the page upload rows straight to the buckets of these projects. A
/// grant names the object, so the policy alone opens nothing.
fn admit_storage(mut answer: Response<Full<Bytes>>, hosts: &Hosts) -> Response<Full<Bytes>> {
    if answer.headers().get("content-type").is_some_and(|kind| kind == "text/html")
        && let Some(policy) = answer.headers_mut().get_mut("content-security-policy")
        && let Ok(text) = policy.to_str()
        && text.contains("frame-ancestors 'none'")
    {
        let buckets: tl_core::Set<_> =
            hosts.values().filter_map(|host| host.project.catalog().bucket()).collect();
        let buckets: String =
            buckets.iter().map(|bucket| format!(" {}/", bucket.trim_end_matches('/'))).collect();
        if let Ok(wider) = format!("{text}; connect-src 'self'{buckets}").parse() {
            *policy = wider;
        }
    }
    answer
}

/// Static files and the deployment mode. Everything else a page asks is an
/// API call or a route of the window itself.
fn page<B>(request: &Request<B>, mode: serde_json::Value) -> HttpReply {
    if request.method() != "GET" {
        return reply(403, "text/plain", Bytes::from_static(b"Workbench access denied"));
    }
    public(request.uri().path(), mode)
}

pub(crate) fn bearer(headers: &hyper::HeaderMap) -> Option<&str> {
    headers.get("authorization")?.to_str().ok()?.strip_prefix("Bearer ")
}
