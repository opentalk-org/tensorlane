//! One signed, bounded and retried S3 request.
use std::sync::{Mutex as Slot, PoisonError};
use std::time::{Duration, SystemTime};

use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use aws_sigv4::http_request::{
    PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
    UriPathNormalizationMode, sign,
};
use aws_sigv4::sign::v4;
use bytes::{Bytes, BytesMut};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::header::{CONTENT_LENGTH, HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode, Url};
use tl_core::{Error, Result, invalid, runtime};
use tokio::sync::{Mutex, Semaphore};

use super::{Provider, S3ObjectsConfig, xml};
use crate::ByteStream;
use crate::keys::check_key;
use tl_types::CasToken;

pub(super) const ATTEMPTS: u32 = 8;
const FIRST_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(3);
/// Longest wait a provider may ask for with `Retry-After`.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(10);
/// Refresh temporary credentials this long before they expire.
const EXPIRY_MARGIN: Duration = Duration::from_secs(60);
/// How long a reply may stay away. Also covers sending the body, so a slow link needs time for a whole part.
const SILENCE: Duration = Duration::from_secs(120);
/// The slowest stream that is not given up sends this much each second.
const SLOWEST: u64 = 128 << 10;
const STREAM_WINDOW: u32 = 8 << 20;
/// Most memory reserved on the word of a `Content-Length` header.
const MAX_RESERVE: u64 = 16 << 20;
/// Sizes S3, R2 and GCS accept for every multipart part but the last. The largest also limits one PUT.
const PART_SIZES: std::ops::RangeInclusive<u64> = 5 << 20..=5 << 30;
/// Characters SigV4 leaves unescaped.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');
const ESCAPED_PATH: &AsciiSet = &ESCAPED.remove(b'/');

pub(super) struct Client {
    http: reqwest::Client,
    /// The same without `SILENCE`, for a body that takes longer than that.
    patient: reqwest::Client,
    bucket: String,
    /// Empty or ending in `/`.
    pub prefix: String,
    region: String,
    pub provider: Provider,
    credentials: SharedCredentialsProvider,
    cached: Mutex<Option<Credentials>>,
    streams: Semaphore,
    pub max_streams: usize,
    pub multipart_threshold: u64,
    pub part_size: u64,
}

pub(super) enum Body {
    /// Control documents, covered by the signature.
    Signed(Bytes),
    /// Object data, sent as `UNSIGNED-PAYLOAD` so that it is not hashed twice.
    Data(Bytes),
    /// The same as a stream of `len` bytes. What was read of it is gone, so there is only one attempt.
    Once { len: u64, parts: Slot<Option<ByteStream>> },
}

/// A header that makes a request fail unless it holds.
pub(super) type Condition = (&'static str, String);

pub(super) struct Request<'a> {
    pub method: Method,
    /// Key below the store prefix, or `None` for the bucket itself.
    pub key: Option<&'a str>,
    pub query: Vec<(&'static str, String)>,
    pub headers: Vec<(&'static str, String)>,
    pub body: Body,
    /// Largest acceptable reply.
    pub max_reply: u64,
}

impl<'a> Request<'a> {
    pub fn new(method: Method, key: Option<&'a str>) -> Self {
        let body = Body::Signed(Bytes::new());
        Self { method, key, query: Vec::new(), headers: Vec::new(), body, max_reply: 64 << 20 }
    }
}

pub(super) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Reply {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name)?.to_str().ok()
    }

    pub fn error(&self, what: &str) -> Error {
        let code = xml::error_code(&self.body).unwrap_or_default();
        let message = format!("{what}: object store replied {} {code}", self.status.as_u16());
        match self.status {
            StatusCode::NOT_FOUND => Error::NotFound(message),
            StatusCode::PRECONDITION_FAILED => Error::PlanStale,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Error::PermissionDenied(message),
            StatusCode::TOO_MANY_REQUESTS => rate_limited(),
            _ => code_error(&code, message),
        }
    }

    pub fn ok(self, what: &str) -> Result<Self> {
        if self.status.is_success() { Ok(self) } else { Err(self.error(what)) }
    }

    fn is_transient(&self) -> bool {
        self.status == StatusCode::REQUEST_TIMEOUT
            || self.status == StatusCode::TOO_MANY_REQUESTS
            || self.status.is_server_error()
    }

    fn retry_after(&self) -> Duration {
        let seconds = self.header("retry-after").and_then(|value| value.parse().ok()).unwrap_or(0);
        Duration::from_secs(seconds).min(MAX_RETRY_AFTER)
    }
}

fn rate_limited() -> Error {
    Error::RateLimited(MAX_BACKOFF.as_millis() as u64)
}

/// Error for an S3 error `code`, wherever in a reply it appears.
pub(super) fn code_error(code: &str, message: String) -> Error {
    match code {
        "SlowDown" => rate_limited(),
        "AccessDenied" => Error::PermissionDenied(message),
        _ => runtime(message),
    }
}

enum Failure {
    /// The connection broke before a complete reply.
    Transport(Error),
    Fatal(Error),
}

/// Exponential backoff with the upper half drawn at random, so that clients spread out.
pub(super) fn backoff(attempt: u32) -> Duration {
    let full = FIRST_BACKOFF.saturating_mul(1 << (attempt - 1).min(10)).min(MAX_BACKOFF);
    full.mul_f64(0.5 + fastrand::f64() / 2.0)
}

impl Client {
    pub fn new(config: S3ObjectsConfig) -> Result<Self> {
        let endpoint = config.endpoint.trim_end_matches('/');
        if !Url::parse(endpoint).is_ok_and(|url| matches!(url.scheme(), "http" | "https")) {
            return Err(invalid("object store endpoint must be an http or https URL"));
        }
        if config.bucket.is_empty() || config.region.is_empty() {
            return Err(invalid("object store needs a bucket and a region"));
        }
        if config.max_streams == 0 {
            return Err(invalid("object store needs at least one stream"));
        }
        if !PART_SIZES.contains(&config.part_size) || config.multipart_threshold > *PART_SIZES.end() {
            return Err(invalid("multipart parts take 5 MiB to 5 GiB and a single PUT at most 5 GiB"));
        }
        let mut prefix = config.prefix.trim_matches('/').to_owned();
        if !prefix.is_empty() {
            check_key(&prefix)?;
            prefix.push('/');
        }
        // One HTTP/2 connection carries every stream, so its window must cover them all: hyper's 5 MiB
        // default caps a whole node at 25 MB/s over a 200 ms link.
        let window = u64::from(STREAM_WINDOW) * config.max_streams as u64;
        let http = || {
            reqwest::Client::builder()
                .user_agent("tensorlane")
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(10))
                .http2_initial_stream_window_size(STREAM_WINDOW)
                .http2_initial_connection_window_size(window.min((1 << 31) - 1) as u32)
                .http2_keep_alive_interval(Duration::from_secs(15))
                .pool_max_idle_per_host(config.max_streams)
        };
        let build = |http: reqwest::ClientBuilder| http.build().map_err(|e| runtime(e.without_url()));
        Ok(Self {
            http: build(http().read_timeout(SILENCE))?,
            patient: build(http())?,
            bucket: format!("{endpoint}/{}", utf8_percent_encode(&config.bucket, ESCAPED)),
            prefix,
            region: config.region,
            provider: config.provider,
            credentials: config.credentials,
            cached: Mutex::new(None),
            streams: Semaphore::new(config.max_streams),
            max_streams: config.max_streams,
            multipart_threshold: config.multipart_threshold,
            part_size: config.part_size,
        })
    }

    /// Send until a conclusive reply arrives. It may describe the effect of an earlier attempt whose
    /// reply was lost.
    pub async fn send(&self, request: Request<'_>) -> Result<Reply> {
        let attempts = if matches!(request.body, Body::Once { .. }) { 1 } else { ATTEMPTS };
        let mut attempt = 1;
        loop {
            let (error, wait) = match self.attempt(&request).await {
                Ok(reply) => {
                    let failed = request.method == Method::POST && xml::error_code(&reply.body).is_some();
                    if !reply.is_transient() && !(failed && reply.status.is_success()) {
                        return Ok(reply);
                    }
                    (reply.error(request.key.unwrap_or("bucket")), reply.retry_after())
                }
                Err(Failure::Transport(error)) => (error, Duration::ZERO),
                Err(Failure::Fatal(error)) => return Err(error),
            };
            if attempt == attempts {
                return Err(error);
            }
            tokio::time::sleep(backoff(attempt).max(wait)).await;
            attempt += 1;
        }
    }

    async fn attempt(&self, request: &Request<'_>) -> std::result::Result<Reply, Failure> {
        let transport = |e: reqwest::Error| Failure::Transport(runtime(e.without_url()));
        let _stream = self.streams.acquire().await.map_err(|e| Failure::Fatal(runtime(e)))?;
        let headers = self.sign(request).await.map_err(Failure::Fatal)?;
        let http = if matches!(request.body, Body::Once { .. }) { &self.patient } else { &self.http };
        let sent = http.request(request.method.clone(), self.url(request)).headers(headers);
        let has_body = matches!(request.method, Method::PUT | Method::POST);
        let sent = match &request.body {
            Body::Signed(body) | Body::Data(body) if has_body => sent.body(body.clone()),
            Body::Signed(_) | Body::Data(_) => sent,
            Body::Once { len, parts } => {
                let parts = parts.lock().unwrap_or_else(PoisonError::into_inner).take();
                let parts = parts.ok_or_else(|| Failure::Fatal(runtime("a stream is only sent once")))?;
                let patience = SILENCE + Duration::from_secs(len / SLOWEST);
                sent.timeout(patience).header(CONTENT_LENGTH, *len).body(reqwest::Body::wrap_stream(parts))
            }
        };
        let mut response = sent.send().await.map_err(transport)?;
        let (status, headers) = (response.status(), std::mem::take(response.headers_mut()));
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            // The keys may have been rotated: ask the provider again next time.
            *self.cached.lock().await = None;
        }
        let too_long = || Failure::Fatal(runtime("object store reply is longer than requested"));
        let mut body = BytesMut::new();
        if request.method != Method::HEAD {
            let expected = response.content_length().unwrap_or(0);
            if expected > request.max_reply {
                return Err(too_long());
            }
            body.reserve(expected.min(MAX_RESERVE) as usize);
            while let Some(chunk) = response.chunk().await.map_err(transport)? {
                if (body.len() + chunk.len()) as u64 > request.max_reply {
                    return Err(too_long());
                }
                body.extend_from_slice(&chunk);
            }
        }
        Ok(Reply { status, headers, body: body.freeze() })
    }

    fn url(&self, request: &Request<'_>) -> String {
        let mut url = self.bucket.clone();
        if let Some(key) = request.key {
            url.push('/');
            url.extend(utf8_percent_encode(&self.prefix, ESCAPED_PATH));
            url.extend(utf8_percent_encode(key, ESCAPED_PATH));
        }
        for (i, (name, value)) in request.query.iter().enumerate() {
            url.push(if i == 0 { '?' } else { '&' });
            url.push_str(name);
            url.push('=');
            url.extend(utf8_percent_encode(value, ESCAPED));
        }
        url
    }

    async fn current_credentials(&self) -> Result<Credentials> {
        // Holding the lock across the call makes concurrent requests share one refresh.
        let mut cached = self.cached.lock().await;
        let fresh = |c: &&Credentials| c.expiry().is_none_or(|at| at > SystemTime::now() + EXPIRY_MARGIN);
        if let Some(credentials) = cached.as_ref().filter(fresh) {
            return Ok(credentials.clone());
        }
        let credentials = self.credentials.provide_credentials().await;
        let credentials =
            credentials.map_err(|e| Error::PermissionDenied(format!("object store credentials: {e}")))?;
        *cached = Some(credentials.clone());
        Ok(credentials)
    }

    async fn sign(&self, request: &Request<'_>) -> Result<HeaderMap> {
        let mut settings = SigningSettings::default();
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        let identity = self.current_credentials().await?.into();
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.region)
            .name("s3")
            .time(SystemTime::now())
            .settings(settings)
            .build()
            .map_err(runtime)?
            .into();
        let body = match &request.body {
            Body::Signed(body) => SignableBody::Bytes(body),
            Body::Data(_) | Body::Once { .. } => SignableBody::UnsignedPayload,
        };
        let url = self.url(request);
        let extra = request.headers.iter().map(|(name, value)| (*name, value.as_str()));
        let signable = SignableRequest::new(request.method.as_str(), &url, extra, body).map_err(runtime)?;
        let (signed, _) = sign(signable, &params).map_err(runtime)?.into_parts();
        let mut headers = HeaderMap::new();
        for (name, value) in &request.headers {
            headers.insert(*name, HeaderValue::from_str(value).map_err(runtime)?);
        }
        for (name, value) in signed.headers() {
            let mut value = HeaderValue::from_str(value).map_err(runtime)?;
            value.set_sensitive(true);
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes()).map_err(runtime)?;
            headers.insert(name, value);
        }
        Ok(headers)
    }

    /// Version token of the object a reply describes, given its ETag.
    pub fn token(&self, reply: &Reply, etag: Option<&str>) -> Result<CasToken> {
        let etag = etag.ok_or_else(|| runtime("object store reply has no ETag"))?.to_owned();
        let provider_gen = match self.provider {
            Provider::S3 => None,
            Provider::Gcs => {
                let generation = reply.header("x-goog-generation");
                Some(generation.ok_or_else(|| runtime("object store reply has no generation"))?.to_owned())
            }
        };
        Ok(CasToken { etag, provider_gen })
    }

    /// Header that makes a request apply only if there is no object.
    pub fn if_absent(&self) -> Condition {
        match self.provider {
            Provider::S3 => ("if-none-match", "*".to_owned()),
            // Generation 0 stands for an absent object.
            Provider::Gcs => ("x-goog-if-generation-match", "0".to_owned()),
        }
    }

    /// Header that makes a request apply only to the version `token`, or `None` if this provider cannot
    /// have issued it. Generation 0 and the ETag `*` have other meanings in a condition.
    pub fn if_version(&self, token: &CasToken) -> Option<Condition> {
        match (self.provider, &token.provider_gen) {
            (Provider::S3, None) if !matches!(token.etag.as_str(), "" | "*") => {
                Some(("if-match", token.etag.clone()))
            }
            (Provider::Gcs, Some(generation)) if generation.parse().is_ok_and(|at: u64| at > 0) => {
                Some(("x-goog-if-generation-match", generation.clone()))
            }
            _ => None,
        }
    }
}
