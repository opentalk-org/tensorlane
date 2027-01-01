//! The objects of a store behind `tl server`. What a token may do with them is up to the server.
mod answer;
mod body;
mod upload;

use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Certificate, Client, Method, RequestBuilder, Response, StatusCode, redirect};
use tl_core::{Error, Result, invalid, raw_hash, runtime};
use tl_types::CasToken;
use tokio::time::timeout;

use self::answer::{Listed, token, unexpected, version};
use self::body::{Body, PAST, content_range};
use crate::keys::{check_key, check_prefix};
use crate::{ByteStream, ObjectEntry, ObjectMeta, Objects, Payload, coalesce_ranges};

const ATTEMPTS: u32 = 3;
const PAUSE: Duration = Duration::from_millis(100);
const CONNECT: Duration = Duration::from_secs(10);
/// How long the server may stay silent within an answer.
const SILENCE: Duration = Duration::from_secs(60);
const PARALLEL: usize = 16;
/// Most keys that the server lists at once.
const PAGE: usize = 1000;
/// Most bytes that one call reads into memory.
const WHOLE: u64 = 1 << 30;
/// Most bytes of a page of a list.
const LISTING: u64 = 8 << 20;
/// Everything but the unreserved characters of RFC 3986 and the slashes of a key.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~').remove(b'/');

/// Object store over `/v1/<project>/objects`.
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
        let mut http = Client::builder().connect_timeout(CONNECT).redirect(redirect::Policy::none());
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

    fn request(&self, method: Method, key: &str) -> RequestBuilder {
        let url = format!("{}/objects/{}", self.project, utf8_percent_encode(key, ESCAPED));
        self.http.request(method, url)
    }

    /// The answer to a request that is safe to repeat, so a passing failure is tried again. Nothing of its body was
    /// read. `patience` is how long the answer may take to begin.
    async fn send(
        &self,
        what: &str,
        patience: Duration,
        request: impl Fn() -> RequestBuilder + Send + Sync,
    ) -> Result<Response> {
        for attempt in 1.. {
            let error = match self.once(what, patience, request()).await? {
                Ok(reply) => return Ok(reply),
                Err(passing) => passing,
            };
            if attempt == ATTEMPTS {
                return Err(error);
            }
            tokio::time::sleep(PAUSE * attempt).await;
        }
        unreachable!("the last attempt returns")
    }

    /// One attempt. The inner error is one that may pass.
    async fn once(
        &self,
        what: &str,
        patience: Duration,
        request: RequestBuilder,
    ) -> Result<std::result::Result<Response, Error>> {
        let sent = timeout(patience, request.bearer_auth(&self.token).send()).await;
        let reply = match sent {
            Ok(Ok(reply)) => reply,
            Ok(Err(error)) => {
                let error = error.without_url();
                return Ok(Err(runtime(format!("no answer from {}: {error}", self.project))));
            }
            Err(_) => return Ok(Err(runtime(format!("no answer from {} in time", self.project)))),
        };
        match reply.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Error::PermissionDenied(format!(
                "{} does not give this login that access to its store: {what}",
                self.project
            ))),
            status if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS => {
                Ok(Err(unexpected(what, status)))
            }
            _ => Ok(Ok(reply)),
        }
    }

    /// The answer for a key, or `None` if there is no such object. Its status fits the question.
    async fn ask(
        &self,
        key: &str,
        range: Option<&Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<Option<Response>> {
        check_key(key)?;
        let version = if_match.map(version).transpose()?;
        let request = || {
            let mut request = self.request(Method::GET, key);
            if let Some(Range { start, end }) = range {
                request = request.header("range", format!("bytes={start}-{}", end - 1));
            }
            match version {
                Some(version) => request.header("if-match", version),
                None => request,
            }
        };
        let reply = self.send(key, SILENCE, request).await?;
        match reply.status() {
            StatusCode::OK if range.is_none() => Ok(Some(reply)),
            StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE if range.is_some() => {
                Ok(Some(reply))
            }
            StatusCode::NOT_FOUND => Ok(None),
            // The object was replaced, perhaps while the server opened it.
            StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT => Err(Error::PlanStale),
            status => Err(unexpected(key, status)),
        }
    }

    /// The body of an object, or exactly `range` of it. `most` bounds one whose length the server does not tell. Every
    /// read of content comes through here.
    async fn open(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
        most: u64,
    ) -> Result<Option<Body>> {
        let Some(reply) = self.ask(key, range.as_ref(), if_match).await? else { return Ok(None) };
        let fault = |what: &str| runtime(format!("{key}: {what}"));
        let told = reply.content_length();
        let expected = match &range {
            None => told,
            Some(range) => {
                match content_range(&reply) {
                    _ if reply.status() == StatusCode::RANGE_NOT_SATISFIABLE => return Err(fault(PAST)),
                    Some((part, _)) if part == *range => {}
                    Some((part, size)) if part.start == range.start && part.end == size => {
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

    async fn read_exact(&self, key: &str, range: Range<u64>, if_match: Option<&CasToken>) -> Result<Bytes> {
        let body = self.open(key, Some(range), if_match, WHOLE).await?;
        body.ok_or_else(|| Error::NotFound(key.into()))?.collect().await
    }

    /// Fail unless `if_match` is the current version, for reads that need no content.
    async fn check_version(&self, key: &str, if_match: Option<&CasToken>) -> Result<()> {
        let Some(expected) = if_match else { return Ok(()) };
        let found = self.head(key).await?.ok_or_else(|| Error::NotFound(key.into()))?;
        if found.token == *expected { Ok(()) } else { Err(Error::PlanStale) }
    }

    async fn listing(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Response> {
        let text = |text: &str| utf8_percent_encode(text, NON_ALPHANUMERIC).to_string();
        let mut url = format!("{}/objects?prefix={}&limit={limit}", self.project, text(prefix));
        if let Some(after) = after {
            url += &format!("&after={}", text(after));
        }
        let reply = self.send("list", SILENCE, || self.http.get(&url)).await?;
        if reply.status() == StatusCode::OK { Ok(reply) } else { Err(unexpected("list", reply.status())) }
    }
}

#[async_trait]
impl Objects for HttpObjects {
    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        check_key(key)?;
        let reply = self.send(key, SILENCE, || self.request(Method::HEAD, key)).await?;
        match reply.status() {
            StatusCode::OK => {}
            StatusCode::NOT_FOUND => return Ok(None),
            status => return Err(unexpected(key, status)),
        }
        // There is no body, so only the header itself tells the length.
        let len = reply.headers().get("content-length").and_then(|len| len.to_str().ok()?.parse().ok());
        let len = len.ok_or_else(|| runtime(format!("{key}: the answer has no size")))?;
        Ok(Some(ObjectMeta { len, token: token(&reply).unwrap_or_default() }))
    }

    async fn get(&self, key: &str) -> Result<Option<(Bytes, CasToken)>> {
        let Some(body) = self.open(key, None, None, WHOLE).await? else { return Ok(None) };
        if body.left > WHOLE {
            return Err(runtime(format!("{key}: an object of {} bytes is only read in parts", body.left)));
        }
        let token = token(&body.reply);
        let body = body.collect().await?;
        // Without a version the content names itself, which is enough to compare two reads.
        let named = || CasToken {
            etag: raw_hash(&body).iter().map(|byte| format!("{byte:02x}")).collect(),
            provider_gen: None,
        };
        let token = token.unwrap_or_else(named);
        Ok(Some((body, token)))
    }

    async fn get_ranges(
        &self,
        key: &str,
        ranges: &[Range<u64>],
        if_match: Option<&CasToken>,
    ) -> Result<Vec<Bytes>> {
        check_key(key)?;
        let plan = coalesce_ranges(ranges)?;
        let total =
            plan.fetches().iter().fold(0u64, |sum, range| sum.saturating_add(range.end - range.start));
        if total > WHOLE {
            return Err(invalid(format!("{key}: {total} bytes are too many for one read")));
        }
        if plan.fetches().is_empty() {
            self.check_version(key, if_match).await?;
        }
        let reads = plan.fetches().iter().cloned().map(|range| self.read_exact(key, range, if_match));
        let bodies: Vec<Bytes> = stream::iter(reads).buffered(PARALLEL).try_collect().await?;
        plan.slice(&bodies)
    }

    async fn get_stream(
        &self,
        key: &str,
        range: Option<Range<u64>>,
        if_match: Option<&CasToken>,
    ) -> Result<ByteStream> {
        check_key(key)?;
        match &range {
            Some(range) if range.start > range.end => return Err(invalid("reversed byte range")),
            Some(range) if range.is_empty() => {
                self.check_version(key, if_match).await?;
                return Ok(stream::empty().boxed());
            }
            _ => {}
        }
        let body = self.open(key, range, if_match, u64::MAX).await?;
        let body = body.ok_or_else(|| Error::NotFound(key.into()))?;
        let parts =
            stream::try_unfold(
                body,
                |mut body| async move { Ok(body.next().await?.map(|part| (part, body))) },
            );
        Ok(parts.boxed())
    }

    async fn put(&self, key: &str, data: Payload) -> Result<CasToken> {
        let len = data.len();
        let (reply, sent) = self.upload(key, data, None).await?;
        match reply.status() {
            // Nobody replaces what is written without a condition, so its version may stay unknown.
            StatusCode::NO_CONTENT => Ok(token(&reply).unwrap_or_default()),
            // The server replaces no object that never changes. Equal values share one, and an earlier attempt may
            // have written it, but only its content tells.
            StatusCode::PRECONDITION_FAILED => {
                let there = self.stored(key, len, sent).await?;
                there.ok_or_else(|| runtime(format!("{key}: there is another object already")))
            }
            status => Err(unexpected(key, status)),
        }
    }

    async fn put_if_absent(&self, key: &str, data: Bytes) -> Result<Option<CasToken>> {
        self.put_payload_if_absent(key, Payload::Bytes(data)).await
    }

    async fn put_payload_if_absent(&self, key: &str, data: Payload) -> Result<Option<CasToken>> {
        self.swap(key, data, ("if-none-match", "*")).await
    }

    async fn put_if_match(&self, key: &str, expected: &CasToken, data: Bytes) -> Result<Option<CasToken>> {
        self.swap(key, Payload::Bytes(data), ("if-match", version(expected)?)).await
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<u64> {
        keys.iter().try_for_each(|key| check_key(key))?;
        let delete = |key: &String| {
            let key = key.clone();
            async move {
                let reply = self.send(&key, SILENCE, || self.request(Method::DELETE, &key)).await?;
                let done = reply.status() == StatusCode::NO_CONTENT;
                if done { Ok(1) } else { Err(unexpected(&key, reply.status())) }
            }
        };
        let deletes: Vec<_> = keys.iter().map(delete).collect();
        stream::iter(deletes)
            .buffer_unordered(PARALLEL)
            .try_fold(0, |sum, one| async move { Ok(sum + one) })
            .await
    }

    async fn list(&self, prefix: &str, after: Option<&str>, limit: usize) -> Result<Vec<ObjectEntry>> {
        check_prefix(prefix)?;
        let (mut entries, mut after) = (Vec::new(), after.map(str::to_owned));
        while entries.len() < limit {
            let most = (limit - entries.len()).min(PAGE);
            let reply = self.listing(prefix, after.as_deref(), most).await?;
            let body = Body { reply, key: "list".into(), left: LISTING, exact: false }.collect().await?;
            let page: Vec<Listed> = serde_json::from_slice(&body).map_err(runtime)?;
            if page.len() > most {
                return Err(runtime("the server lists more objects than it was asked for"));
            }
            let last = page.len() < most;
            for Listed { key, size, modified_ms } in page {
                // Whoever goes on after the last key must not come by the same ones again.
                if !key.starts_with(prefix) || after.as_ref().is_some_and(|after| key <= *after) {
                    return Err(runtime("the server lists objects that nobody asked for"));
                }
                after = Some(key.clone());
                entries.push(ObjectEntry { key, len: size, modified_ms });
            }
            if last {
                break;
            }
        }
        Ok(entries)
    }

    async fn server_time_ms(&self) -> Result<u64> {
        let reply = self.listing("", None, 0).await?;
        let time = reply.headers().get("tl-store-time").and_then(|time| time.to_str().ok()?.parse().ok());
        // A connection with an unread body cannot serve the next request.
        Body { reply, key: "list".into(), left: LISTING, exact: false }.collect().await?;
        time.ok_or_else(|| runtime("the server does not tell the clock of its store"))
    }
}
