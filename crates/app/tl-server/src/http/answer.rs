//! Answers: JSON records, one on each line, or an Arrow stream.
use std::convert::Infallible;

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::header::{HeaderValue, IntoHeaderName};
use hyper::{Response, StatusCode};
use serde::Serialize;
use tl_api::{About, Fault, Reply};
use tl_core::{Error, Result, runtime};
use tl_engine::BatchStream;

use super::rows;
use crate::auth::Refusal;

pub(super) const ARROW: &str = "application/vnd.apache.arrow.stream";
const LINES: &str = "application/x-ndjson";
const DONE: &[u8] = b"\"Done\"\n";

/// An error in the middle of it cuts the connection, so that nobody takes a part for the whole.
pub(crate) type Body = UnsyncBoxBody<Bytes, std::io::Error>;
pub(crate) type Lines = BoxStream<'static, Result<Bytes>>;

/// What an operation says.
pub(crate) enum Answer {
    /// Records, after which it is done.
    Lines(Lines),
    /// The same, but the answer begins at once, because the first record may take as long as it likes.
    Live(Lines),
    /// Records that end with `Continue`.
    Open(Lines),
    Arrow(Lines),
}

/// One record.
pub(crate) fn line(value: &impl Serialize) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(value).map_err(runtime)?;
    line.push(b'\n');
    Ok(line)
}

/// One record by its name.
pub(crate) fn record(name: &str, value: &impl Serialize) -> Result<Vec<u8>> {
    line(&std::collections::BTreeMap::from([(name, value)]))
}

/// A record whose errors have the form that clients read.
pub(crate) fn failed(error: &Error, about: About) -> Vec<u8> {
    record("Failed", &Fault::new(error, about)).unwrap_or_else(|_| b"{\"Failed\":null}\n".to_vec())
}

/// Several records, complete.
pub(crate) fn lines(replies: &[Reply]) -> Result<Bytes> {
    let lines = replies.iter().map(line).collect::<Result<Vec<_>>>()?;
    Ok(lines.concat().into())
}

impl Answer {
    pub fn complete(lines: impl Into<Bytes>) -> Self {
        Self::Lines(stream::iter([Ok(lines.into())]).boxed())
    }

    pub fn one(reply: Reply) -> Result<Self> {
        Ok(Self::complete(line(&reply)?))
    }

    pub fn many(replies: impl IntoIterator<Item = Reply>) -> Result<Self> {
        Ok(Self::complete(lines(&replies.into_iter().collect::<Vec<_>>())?))
    }

    pub fn rows(batches: BatchStream, limits: (Option<u64>, Option<u64>), arrow: bool) -> Self {
        let batches = rows::limited(batches, limits.0);
        match arrow {
            true => Self::Arrow(rows::bounded(rows::arrow(batches), limits.1)),
            false => Self::Lines(rows::bounded(rows::json(batches), limits.1)),
        }
    }
}

fn body(frames: impl futures::Stream<Item = std::io::Result<Bytes>> + Send + 'static) -> Body {
    BodyExt::boxed_unsync(StreamBody::new(frames.map_ok(Frame::data)))
}

fn full(bytes: Bytes) -> Body {
    Full::new(bytes).map_err(|never: Infallible| match never {}).boxed_unsync()
}

fn set(response: &mut Response<Body>, name: impl IntoHeaderName, value: &'static str) {
    response.headers_mut().insert(name, HeaderValue::from_static(value));
}

/// Wait for the first record unless the answer is live, so that an early error still has a status, and send the rest
/// as it comes.
pub(crate) async fn finish(answer: Answer) -> Result<Response<Body>> {
    let live = matches!(answer, Answer::Live(_));
    let (mut said, end, kind) = match answer {
        Answer::Lines(said) | Answer::Live(said) => (said, Some(DONE), LINES),
        Answer::Open(said) => (said, None, LINES),
        Answer::Arrow(said) => (said, None, ARROW),
    };
    let first = if live { None } else { said.next().await.transpose()? };
    let rest = stream::iter(first.map(Ok)).chain(said).chain(stream::iter(end.map(|end| Ok(end.into()))));
    // After a failure nothing follows, not even the end.
    let mut ended = false;
    let rest = rest.map(move |part| match part {
        _ if ended => None,
        Ok(part) => Some(Ok(part)),
        Err(error) => {
            ended = true;
            Some(match kind {
                LINES => Ok(failed(&error, About::default()).into()),
                _ => Err(std::io::Error::other(error.code())),
            })
        }
    });
    let mut response = Response::new(body(
        rest.take_while(|part| std::future::ready(part.is_some())).filter_map(std::future::ready),
    ));
    describe(&mut response, kind);
    set(&mut response, "tl-upload", "inline");
    Ok(response)
}

fn describe(response: &mut Response<Body>, kind: &'static str) {
    set(response, "content-type", kind);
    set(response, "cache-control", "no-store");
    set(response, "x-content-type-options", "nosniff");
}

/// A complete answer outside of the API.
pub(crate) fn plain(status: u16, kind: &'static str, bytes: impl Into<Bytes>) -> Response<Body> {
    let mut response = Response::new(full(bytes.into()));
    *response.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    describe(&mut response, kind);
    response
}

/// The same, sent while it is read. An error cuts it.
pub(crate) fn streamed(
    kind: &'static str,
    parts: impl futures::Stream<Item = Result<Bytes>> + Send + 'static,
) -> Response<Body> {
    let mut response = Response::new(body(parts.map_err(|error| std::io::Error::other(error.code()))));
    describe(&mut response, kind);
    response
}

pub(crate) fn json(status: u16, value: &serde_json::Value) -> Response<Body> {
    plain(status, "application/json", value.to_string())
}

fn status(error: &Error) -> u16 {
    match error {
        Error::Definition(_) | Error::Schema(_) | Error::Planning(_) => 400,
        Error::PermissionDenied(_) => 403,
        Error::NotFound(_) => 404,
        Error::PlanStale => 409,
        Error::VersionGone(_) => 410,
        Error::RateLimited(_) => 429,
        Error::Runtime(_) | Error::Call(_) => 500,
    }
}

pub(super) fn refuse(refusal: &Refusal) -> Response<Body> {
    let (status, error, about) = match refusal {
        Refusal::Unknown => {
            let message = "no project of this name opens with this token";
            (401, &Error::PermissionDenied(message.into()), About::default())
        }
        Refusal::Failed(error, about) => (status(error), error, (**about).clone()),
    };
    let mut response = plain(status, LINES, failed(error, about));
    if status == 401 {
        set(&mut response, "www-authenticate", "Bearer");
    }
    if let Error::RateLimited(ms) = error {
        response.headers_mut().insert("retry-after", ms.div_ceil(1000).into());
    }
    response
}

/// Pages of other sites may ask, and each token says which of them may use it.
pub(super) fn preflight() -> Response<Body> {
    let mut response = Response::new(full(Bytes::new()));
    *response.status_mut() = StatusCode::NO_CONTENT;
    set(&mut response, "access-control-allow-methods", "GET, POST");
    let headers = "authorization, content-type, accept, idempotency-key, range";
    set(&mut response, "access-control-allow-headers", headers);
    set(&mut response, "access-control-max-age", "600");
    response
}

/// Requests carry no cookies, so a page may read whatever its token got it.
pub(crate) fn readable(response: &mut Response<Body>, origin: HeaderValue) {
    response.headers_mut().insert("access-control-allow-origin", origin);
    set(response, "vary", "origin");
    set(response, "access-control-expose-headers", "tl-upload, content-range, retry-after");
}
