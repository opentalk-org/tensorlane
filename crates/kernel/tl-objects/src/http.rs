//! The objects of a store behind `tl server`, which hands them out and takes none.
use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, TryStreamExt, stream};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Certificate, Client, Response, StatusCode, redirect};
use tl_core::{Error, Result, invalid, raw_hash, runtime};
use tl_types::CasToken;

use crate::keys::check_key;
use crate::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload, coalesce_ranges};

const ATTEMPTS: u32 = 3;
const PAUSE: Duration = Duration::from_millis(100);
const CONNECT: Duration = Duration::from_secs(10);
/// How long the server may stay silent within an answer.
const SILENCE: Duration = Duration::from_secs(60);
const PARALLEL_READS: usize = 16;
/// Most bytes that one call reads into memory.
const WHOLE: u64 = 1 << 30;
/// Everything but the unreserved characters of RFC 3986 and the slashes of a key.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~').remove(b'/');

/// Read-only object store over `GET /v1/<project>/objects/<key>`.
pub struct HttpObjects {
    http: Client,
    /// Address of the project, without a slash at the end.
    project: String,
    token: String,
}

impl HttpObjects {
    /// `server` is `https://host`, and `ca` a private trust root as PEM or DER.
    pub fn new(server: &str, project: &str, token: &str, ca: Option<&[u8]>) -> Result<Self> {
        // A redirect could take the token elsewhere.
        let mut http = Client::builder()
            .connect_timeout(CONNECT)
            .read_timeout(SILENCE)
            .redirect(redirect::Policy::none());
        if let Some(ca) = ca {
            let root = Certificate::from_pem(ca).or_else(|_| Certificate::from_der(ca));
            let root = root.map_err(|_| invalid("the login has a bad certificate"))?;
            http = http.tls_built_in_root_certs(false).add_root_certificate(root);
        }
        let project = utf8_percent_encode(project, NON_ALPHANUMERIC);
        Ok(Self {
            http: http.build().map_err(runtime)?,
            project: format!("{}/v1/{project}", server.trim_end_matches('/')),
            token: token.to_owned(),
        })
    }

    /// The answer for a key, or `None` if there is no such object. Its status fits the question, and nothing of its
    /// body was read. Asking twice is safe, so a passing failure is tried again.
    async fn ask(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<Response>> {
        check_key(key)?;
        let url = format!("{}/objects/{}", self.project, utf8_percent_encode(key, ESCAPED));
        for attempt in 1.. {
            let mut request = self.http.get(&url).bearer_auth(&self.token);
            if let Some(Range { start, end }) = &range {
                request = request.header("range", format!("bytes={start}-{}", end - 1));
            }
            let error = match request.send().await {
                Ok(reply) => match reply.status() {
                    StatusCode::OK if range.is_none() => return Ok(Some(reply)),
                    StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE if range.is_some() => {
                        return Ok(Some(reply));
                    }
                    StatusCode::NOT_FOUND => return Ok(None),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                        return Err(Error::PermissionDenied(format!(
                            "{} does not let this login read its store",
                            self.project
                        )));
                    }
                    status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                        runtime(format!("{key}: the server answered {status}"))
                    }
                    status => return Err(runtime(format!("{key}: the server answered {status}"))),
                },
                Err(error) => runtime(format!("no answer from {}: {}", self.project, error.without_url())),
            };
            if attempt == ATTEMPTS {
                return Err(error);
            }
            tokio::time::sleep(PAUSE * attempt).await;
        }
        unreachable!("the last attempt returns")
    }

    /// The body of an object, or exactly `range` of it. `most` bounds one whose length the server does not tell. Every
    /// read of content comes through here.
    async fn open(&self, key: &str, range: Option<Range<u64>>, most: u64) -> Result<Option<Body>> {
        let Some(reply) = self.ask(key, range.clone()).await? else { return Ok(None) };
        let fault = |what: &str| runtime(format!("{key}: {what}"));
        let told = reply.content_length();
        let expected = match &range {
            None => told,
            Some(range) => {
                match content_range(&reply) {
                    _ if reply.status() == StatusCode::RANGE_NOT_SATISFIABLE => return Err(fault(PAST)),
                    Some((Some(part), _)) if part == *range => {}
                    Some((Some(part), size)) if part.start == range.start && part.end == size => {
                        return Err(fault(PAST));
                    }
                    _ => return Err(fault("the server answered with another byte range")),
                }
                Some(range.end - range.start)
            }
        };
        if told.is_some_and(|told| Some(told) != expected) {
            return Err(fault("the answer is not as long as its byte range"));
        }
        let (left, exact) = (expected.unwrap_or(most), expected.is_some());
        Ok(Some(Body { reply, key: key.to_owned(), left, exact }))
    }

    async fn read_exact(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let body = self.open(key, Some(range), WHOLE).await?.ok_or_else(|| Error::NotFound(key.into()))?;
        body.collect().await
    }
}

const PAST: &str = "byte range past the end";
/// Most memory that is taken for an answer before any of it is there.
const ROOM: u64 = 4 << 20;

/// The part of the object that an answer has, and the size of the whole. A range that starts behind the end has no
/// part.
fn content_range(reply: &Response) -> Option<(Option<Range<u64>>, u64)> {
    let text = reply.headers().get("content-range")?.to_str().ok()?;
    let (part, size) = text.strip_prefix("bytes ")?.split_once('/')?;
    let size = size.parse().ok()?;
    if part == "*" {
        return Some((None, size));
    }
    let (first, last) = part.split_once('-')?;
    let (start, end) = (first.parse().ok()?, last.parse::<u64>().ok()?.checked_add(1)?);
    (start < end && end <= size).then_some((Some(start..end), size))
}

/// Content that is checked while it comes. No byte beyond the expected ones is ever handed on.
struct Body {
    reply: Response,
    key: String,
    /// Bytes that may still come.
    left: u64,
    /// Whether all of them have to.
    exact: bool,
}

impl Body {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        let part = self.reply.chunk().await.map_err(cut)?;
        let len = part.as_ref().map_or(0, |part| part.len() as u64);
        self.left = self
            .left
            .checked_sub(len)
            .ok_or_else(|| runtime(format!("{}: the answer is longer than it may be", self.key)))?;
        if part.is_none() && self.exact && self.left > 0 {
            return Err(runtime(format!("{}: the answer ended too early", self.key)));
        }
        Ok(part)
    }

    async fn collect(mut self) -> Result<Bytes> {
        // The length is only what the server claims, so more room than this waits for the bytes themselves.
        let room = if self.exact { self.left.min(ROOM) } else { 0 };
        let mut all = BytesMut::with_capacity(room as usize);
        while let Some(part) = self.next().await? {
            all.extend_from_slice(&part);
        }
        Ok(all.freeze())
    }
}

fn cut(error: reqwest::Error) -> Error {
    runtime(format!("the answer of the server was cut short: {}", error.without_url()))
}

/// Nobody can hold on to a version of an object that the server replaces.
fn unversioned(if_match: Option<&CasToken>) -> Result<()> {
    if_match.map_or(Ok(()), |_| Err(invalid("a server hands out no versions of an object")))
}

fn read_only<T>() -> Result<T> {
    Err(Error::PermissionDenied(
        "a store is read-only through its server, use the address of its bucket to change it".into(),
    ))
}

#[async_trait]
impl Objects for HttpObjects {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        let Some(reply) = self.ask(key, Some(0..1)).await? else { return Ok(None) };
        let len = match (reply.status(), content_range(&reply)) {
            (StatusCode::PARTIAL_CONTENT, Some((Some(Range { start: 0, end: 1 }), len))) => {
                // A connection with an unread body cannot serve the next request.
                Body { reply, key: key.to_owned(), left: 1, exact: true }.collect().await?;
                len
            }
            // An empty object has no first byte.
            (StatusCode::RANGE_NOT_SATISFIABLE, Some((None, 0))) => 0,
            _ => return Err(runtime(format!("{key}: the answer has no size"))),
        };
        // Only `get` sees the content, which is what names a version here.
        Ok(Some(ObjectMeta { len, token: CasToken::default() }))
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        let Some(body) = self.open(key, None, WHOLE).await? else { return Ok(None) };
        if body.left > WHOLE {
            return Err(runtime(format!("{key}: an object of {} bytes is only read in parts", body.left)));
        }
        let body = body.collect().await?;
        let etag = raw_hash(&body).iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(Some((body, CasToken { etag, provider_gen: None })))
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        unversioned(if_match)?;
        check_key(key)?;
        let plan = coalesce_ranges(ranges)?;
        let total =
            plan.fetches().iter().fold(0u64, |sum, range| sum.saturating_add(range.end - range.start));
        if total > WHOLE {
            return Err(invalid(format!("{key}: {total} bytes are too many for one read")));
        }
        let reads = plan.fetches().iter().cloned().map(|range| self.read_exact(key, range));
        let bodies: Vec<Bytes> = stream::iter(reads).buffered(PARALLEL_READS).try_collect().await?;
        plan.slice(&bodies)
    }

    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        unversioned(if_match)?;
        check_key(key)?;
        match &range {
            Some(range) if range.start > range.end => return Err(invalid("reversed byte range")),
            Some(range) if range.is_empty() => return Ok(stream::empty().boxed()),
            _ => {}
        }
        let body = self.open(key, range, u64::MAX).await?.ok_or_else(|| Error::NotFound(key.into()))?;
        let parts =
            stream::try_unfold(
                body,
                |mut body| async move { Ok(body.next().await?.map(|part| (part, body))) },
            );
        Ok(parts.boxed())
    }

    async fn put(&self, _: &str, _: Payload) -> Result<CasToken> {
        read_only()
    }

    async fn put_if_absent(&self, _: &str, _: Bytes) -> Result<Option<CasToken>> {
        read_only()
    }

    async fn put_if_match(&self, _: &str, _: &CasToken, _: Bytes) -> Result<Option<CasToken>> {
        read_only()
    }

    async fn delete_batch(&self, _: &[String]) -> Result<u64> {
        read_only()
    }

    async fn list(&self, _: &str, _: Option<&str>, _: usize) -> Result<Vec<ObjectEntry>> {
        Err(invalid("a server does not list the objects of its stores"))
    }

    async fn server_time_ms(&self) -> Result<u64> {
        Err(invalid("a server does not tell the clock of its stores"))
    }
}
