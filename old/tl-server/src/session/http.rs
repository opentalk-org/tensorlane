//! The HTTP encoding of the session API: `POST /v1/<project>/<Operation>`.
//! A request is decoded once into an `Operation` and runs in the same
//! `execute` as a `tl` command, which answers through its `Exchange`.
use crate::Ask;
use exchange::{Answer, Ending, Running, Turn};
use futures::StreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode,
    body::{Bytes, Frame, Incoming},
    header::HeaderValue,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use parked::Waiting;
use std::{convert::Infallible, io, pin::Pin, sync::Arc};
use tl_api::{About, Fault, Operation};
use tl_core::{Error, Result, invalid, runtime};
use tl_run::Once;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{mpsc, watch},
};

mod door;
mod exchange;
mod feed;
mod parked;
mod request;
mod rows;
#[cfg(test)]
pub(crate) use rows::rows as json_rows;

pub(crate) use door::{Hosted, Local, Window};
pub(crate) use exchange::Exchange;
pub(crate) use parked::{Holder, Parked};
pub(crate) use request::{decode, unread};

const ARROW: &str = "application/vnd.apache.arrow.stream";
const LINES: &str = "application/x-ndjson";

pub(crate) type Body = UnsyncBoxBody<Bytes, io::Error>;

/// Where requests enter a process: it finds the project a request names,
/// checks the caller, and runs the operation there.
pub(crate) trait Door: Send + Sync + 'static {
    /// An admitted request. Holding it keeps the project open.
    type Entry: Send + 'static;
    /// How this server takes the rows of an edit: `inline` in the request, or
    /// `direct` to storage with a grant.
    const UPLOAD: &'static str;

    fn admit(
        &self,
        project: &str,
        headers: &HeaderMap,
        ask: Ask<'_>,
    ) -> std::result::Result<Self::Entry, Refusal>;

    /// Who an admitted request comes from, and the edits waiting here.
    fn holder(&self, entry: &Self::Entry) -> Holder;
    fn parked(&self) -> &Parked;

    fn run(
        &self,
        entry: &Self::Entry,
        exchange: &Exchange,
        operation: Operation,
        once: Option<Once>,
    ) -> impl Future<Output = Result<()>> + Send;
}

/// Why nothing ran.
pub(crate) enum Refusal {
    Failed(Error, Box<About>),
    /// This owner is leaving. The request never started, so it is safe to
    /// repeat at the successor, even when it changes something.
    Stopping,
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Refusal::Failed(error, Box::default())
    }
}

/// Serve one connection until the client closes it. Once `stop` changes it
/// takes no further request and ends after the answer it is giving.
pub(crate) async fn connection<D: Door>(
    io: impl AsyncRead + AsyncWrite + Unpin + Send,
    door: Arc<D>,
    mut stop: watch::Receiver<()>,
) {
    let stopping = stop.clone();
    let service = service_fn(|request| {
        let (door, stop) = (door.clone(), stopping.clone());
        async move { Ok::<_, Infallible>(respond(door, request, stop).await) }
    });
    let mut connection = std::pin::pin!(http1::Builder::new().serve_connection(TokioIo::new(io), service));
    // A client that disconnects ends its own requests; there is no one to tell.
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = stop.changed() => connection.as_mut().graceful_shutdown(),
    }
    let _ = connection.await;
}

pub(crate) async fn respond<D: Door>(
    door: Arc<D>,
    request: Request<Incoming>,
    stop: watch::Receiver<()>,
) -> Response<Body> {
    let origin = request.headers().get("origin").cloned();
    let mut response = if request.method() == "OPTIONS" && origin.is_some() {
        preflight()
    } else if let Some(ticket) = file(request.uri().path()) {
        download(ticket, request.headers()).await.unwrap_or_else(|error| refuse(&error.into()))
    } else {
        answer(door, request, stop).await.unwrap_or_else(|refusal| refuse(&refusal))
    };
    response.headers_mut().insert("tl-upload", HeaderValue::from_static(D::UPLOAD));
    readable(&mut response, origin);
    response
}

/// Let the page that asked read the answer.
pub(crate) fn readable(response: &mut Response<Body>, origin: Option<HeaderValue>) {
    // Every request is checked against its token's own list of pages, and
    // carries no cookies, so a page may read the answer it was given.
    if let Some(origin) = origin {
        response.headers_mut().insert("access-control-allow-origin", origin);
        response.headers_mut().insert("vary", HeaderValue::from_static("origin"));
        let readable = HeaderValue::from_static("tl-upload, content-range");
        response.headers_mut().insert("access-control-expose-headers", readable);
    }
}

/// A complete answer of one record.
pub(crate) fn said(record: &str) -> Response<Body> {
    let text = format!("{record}\n\"Done\"\n");
    let mut response = Response::new(Full::from(text).map_err(|never| match never {}).boxed_unsync());
    describe(&mut response, LINES);
    response
}

/// The ticket in `GET /v1/<project>/File/<ticket>`. A player cannot send a
/// token, so the ticket alone opens that one file until it expires.
pub(crate) fn file(path: &str) -> Option<&str> {
    let (project, ticket) = path.strip_prefix("/v1/")?.split_once("/File/")?;
    (!project.is_empty() && !project.contains('/') && !ticket.contains('/')).then_some(ticket)
}

async fn download(ticket: &str, headers: &HeaderMap) -> Result<Response<Body>> {
    let range = headers.get("range").and_then(|range| range.to_str().ok()).unwrap_or_default();
    let found = super::boundary::session_media().range_blind(None, ticket, range).await?;
    let found =
        found.ok_or_else(|| Error::NotFound("no such file link or range; ask for a new link".into()))?;
    Ok(found.map(|bytes| bytes.map_err(|never| match never {}).boxed_unsync()))
}

/// A browser asks before it sends a token from another site.
pub(crate) fn preflight() -> Response<Body> {
    let mut response = Response::new(Full::default().map_err(|never| match never {}).boxed_unsync());
    *response.status_mut() = StatusCode::NO_CONTENT;
    for (name, value) in [
        ("access-control-allow-methods", "POST"),
        ("access-control-allow-headers", "authorization, content-type, accept, idempotency-key"),
        ("access-control-max-age", "600"),
    ] {
        response.headers_mut().insert(name, HeaderValue::from_static(value));
    }
    response
}

/// The site of the page that sent a request, when it is another one.
pub(crate) fn foreign(headers: &HeaderMap) -> Option<&str> {
    let origin = headers.get("origin")?.to_str().unwrap_or("null");
    let host = headers.get("host").and_then(|host| host.to_str().ok());
    // A proxy that ends HTTPS may rewrite the host, but no page can choose
    // what its browser says about the site.
    let same = origin.split_once("://").is_some_and(|(_, own)| Some(own) == host)
        || headers.get("sec-fetch-site").is_some_and(|site| site == "same-origin");
    (!same).then_some(origin)
}

/// The project and operation a path names, or None for any other route.
pub(crate) fn route(path: &str) -> Option<(String, &str)> {
    let (project, name) = path.strip_prefix("/v1/")?.split_once('/')?;
    let operation = name.starts_with(|c: char| c.is_ascii_uppercase());
    operation.then(|| super::ui::projects::decode(project)).flatten().map(|project| (project, name))
}

async fn answer<D: Door>(
    door: Arc<D>,
    request: Request<Incoming>,
    stop: watch::Receiver<()>,
) -> std::result::Result<Response<Body>, Refusal> {
    let (parts, body) = request.into_parts();
    let path = parts.uri.path();
    let (project, name) = route(path).ok_or_else(|| Error::NotFound(format!("no such route: {path}")))?;
    if parts.method != "POST" {
        return Err(invalid("expected POST").into());
    }
    let arrow = parts.headers.get("accept").is_some_and(|v| v == ARROW);
    let mut body = request::Body::new(body);
    let (out, chunks) = mpsc::channel(exchange::CHUNKS);
    if name == request::CONTINUE {
        let (id, rest) = request::resumed(&mut body).await?;
        let entry = door.admit(&project, &parts.headers, Ask::Resume)?;
        let Waiting { holder, running, turns } = door.parked().resume(&id, &door.holder(&entry))?;
        turns.try_send(Turn { rest, body, out }).map_err(|_| parked::missing())?;
        let ending = Ending { arrow: false, committed: false, endless: false };
        let about = About::default();
        return give(door, chunks, running, ending, about, stop, holder, turns).await;
    }
    if name == feed::FEED {
        let part = request::value(name, &mut body).await?;
        let entry = door.admit(&project, &parts.headers, Ask::Resume)?;
        let wanted = door.parked().feeds.give(part, &door.holder(&entry)).await?;
        return Ok(said(&format!("{{\"Fed\":{wanted}}}")));
    }
    // Nothing is refused before the request is read: closing on a body that
    // is still being sent can cost the client the reason.
    let (operation, json, rest) = request::decode(name, &mut body).await?;
    let key = request::repeats(&parts.headers)?;
    if arrow && !matches!(operation, Operation::Sql { .. } | Operation::Inspect { .. }) {
        return Err(invalid("only rows can be answered as Arrow").into());
    }
    if let Operation::Watch(watched) = &operation {
        tl_api::watchable(watched)?;
    }
    let about = About::request(&operation);
    let entry = door.admit(&project, &parts.headers, Ask::Operation(&operation))?;
    // These answer at once: their first change may be far away.
    let committed = matches!(operation, Operation::Subscribe(_) | Operation::Watch(_));
    let ending = Ending { arrow, committed, endless: super::endless(&operation) };
    let holder = door.holder(&entry);
    let once = key.map(|key| Once::new(&holder.principal, key, name, &json));
    let (exchange, turns) =
        Exchange::new(Turn { rest, body, out }, arrow, (door.parked().feeds.clone(), holder.clone()));
    let (runner, keyed) = (door.clone(), once.is_some());
    let handler = tokio::spawn(async move { runner.run(&entry, &exchange, operation, once).await });
    give(door, chunks, Running::new(handler, keyed), ending, about, stop, holder, turns).await
}

/// Answer with what the handler makes. The first line decides the status, so
/// a request that fails before it answers anything is an error response and
/// never a broken success.
#[allow(clippy::too_many_arguments)]
async fn give<D: Door>(
    door: Arc<D>,
    chunks: mpsc::Receiver<exchange::Chunk>,
    running: Running,
    ending: Ending,
    about: About,
    stop: watch::Receiver<()>,
    holder: Holder,
    turns: mpsc::Sender<Turn>,
) -> std::result::Result<Response<Body>, Refusal> {
    let mut waiting = Some((holder, turns));
    let park = move |id, running| {
        let (holder, turns) = waiting.take().ok_or_else(|| runtime("an answer pauses once"))?;
        door.parked().park(id, Waiting { holder, running, turns })
    };
    let answer = Answer { chunks, running, ending, about: about.clone(), stop, park };
    let mut chunks = Box::pin(answer.stream()).peekable();
    if !ending.committed
        && let Some(Err(error)) = Pin::new(&mut chunks).peek().await
    {
        return Err(Refusal::Failed(error.clone(), Box::new(about)));
    }
    let frames = chunks.map(|chunk| chunk.map(Frame::data).map_err(|e| io::Error::other(e.to_string())));
    let mut response = Response::new(StreamBody::new(frames).boxed_unsync());
    describe(&mut response, if ending.arrow { ARROW } else { LINES });
    Ok(response)
}

fn describe(response: &mut Response<Body>, mime: &'static str) {
    response.headers_mut().insert("content-type", HeaderValue::from_static(mime));
    response.headers_mut().insert("cache-control", HeaderValue::from_static("no-store"));
}

pub(crate) fn refuse(refusal: &Refusal) -> Response<Body> {
    let (status, fault) = match refusal {
        Refusal::Stopping => {
            let stopping = runtime("the owner is stopping; connect to its successor");
            (StatusCode::SERVICE_UNAVAILABLE, Fault::new(&stopping, About::default()))
        }
        Refusal::Failed(error, about) => (status(error), Fault::new(error, (**about).clone())),
    };
    let line = exchange::failed(&fault).unwrap_or_default();
    let mut response = Response::new(Full::new(line).map_err(|never| match never {}).boxed_unsync());
    *response.status_mut() = status;
    describe(&mut response, LINES);
    response
}

fn status(error: &Error) -> StatusCode {
    match error {
        Error::Definition(_) | Error::Schema(_) | Error::Planning(_) => StatusCode::BAD_REQUEST,
        Error::PermissionDenied(_) => StatusCode::FORBIDDEN,
        Error::NotFound(_) => StatusCode::NOT_FOUND,
        Error::PlanStale => StatusCode::CONFLICT,
        Error::VersionGone(_) => StatusCode::GONE,
        Error::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
        Error::Runtime(_) | Error::Call(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
