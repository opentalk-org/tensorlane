//! R2, S3 and the GCS XML API share one SigV4 client. It owns the only signing
//! identity. Only nonsensitive location information belongs in the catalog.
mod delete;
mod grants;
mod objects;
mod parts;
mod purge;
mod resumable;
pub use parts::R2Upload;
pub use purge::Unversioned;

use crate::{Condition, tag_value};
use aws_credential_types::Credentials;
use aws_sigv4::{
    http_request::{
        PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
        UriPathNormalizationMode, sign,
    },
    sign::v4,
};
use reqwest::{
    Client, Method, Url,
    header::{self, HeaderMap, HeaderValue},
};
use std::{
    env,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tl_core::{Error, Result, invalid, repo_path, runtime};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone)]
pub struct R2 {
    client: Client,
    bucket: Url,
    credentials: Credentials,
    provider: String,
    region: String,
    slots: Arc<Semaphore>,
    limit: u64,
}

fn setting(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_graphic()) => Ok(Some(v)),
        Err(env::VarError::NotPresent) => Ok(None),
        _ => Err(invalid(format!("invalid {name}"))),
    }
}

fn required(name: &str) -> Result<String> {
    setting(name)?.ok_or_else(|| invalid(format!("R2 requires {name}")))
}

#[derive(Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bucket {
    provider: String,
    name: String,
    account_id: Option<String>,
    region: Option<String>,
    endpoint: Option<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BucketKeys {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

fn region(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 48
        && value.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

const GCS: &str = "storage.googleapis.com";

impl Bucket {
    pub fn open(&self, keys: BucketKeys, concurrency: usize, limit: u64) -> Result<R2> {
        if concurrency == 0 || concurrency > Semaphore::MAX_PERMITS || limit == 0 {
            return Err(invalid("invalid transfer budget"));
        }
        let name = &self.name;
        if !(3..=63).contains(&name.len())
            || name.starts_with('-')
            || name.ends_with('-')
            || !name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(invalid("invalid bucket name"));
        }
        let emulator = self.endpoint.as_deref().filter(|local| {
            local
                .strip_prefix("http://")
                .and_then(|s| s.parse::<std::net::SocketAddr>().ok())
                .is_some_and(|s| s.ip().is_loopback() && s.port() != 0)
        });
        if self.endpoint.is_some() && emulator.is_none() {
            return Err(invalid("custom bucket endpoints must use loopback"));
        }
        let endpoint =
            match (self.provider.as_str(), self.account_id.as_deref(), self.region.as_deref(), emulator) {
                ("r2", Some(id), None, None)
                    if id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()) =>
                {
                    format!("https://{id}.r2.cloudflarestorage.com")
                }
                ("r2", None, None, Some(local)) => local.to_string(),
                ("s3", None, Some(r), local) if region(r) => {
                    local.map_or_else(|| format!("https://s3.{r}.amazonaws.com"), String::from)
                }
                ("gcs", None, None, None) if keys.session_token.is_none() => format!("https://{GCS}"),
                _ => return Err(invalid("expected R2 account, S3 region or GCS HMAC bucket")),
            };
        let bucket =
            Url::parse(&format!("{endpoint}/{name}")).map_err(|_| invalid("invalid bucket location"))?;
        let valid = |v: &String| !v.is_empty() && v.bytes().all(|b| b.is_ascii_graphic());
        if !valid(&keys.access_key_id)
            || !valid(&keys.secret_access_key)
            || !keys.session_token.as_ref().is_none_or(valid)
        {
            return Err(invalid("invalid bucket credentials"));
        }
        let credentials = Credentials::new(
            keys.access_key_id,
            keys.secret_access_key,
            keys.session_token,
            None,
            "Tensorlane",
        );
        let region = self.region.clone().unwrap_or_else(|| "auto".into());
        let client = crate::http_client(concurrency)?;
        Ok(R2 {
            client,
            bucket,
            credentials,
            provider: self.provider.clone(),
            region,
            slots: Arc::new(Semaphore::new(concurrency)),
            limit,
        })
    }
}

impl R2 {
    /// Public routing hint. Do not expose the bucket URL, account or signing identity.
    pub fn zone(&self) -> String {
        if self.provider == "s3" { format!("s3/{}", self.region) } else { self.provider.clone() }
    }

    pub fn open(concurrency: usize, limit: u64) -> Result<Self> {
        Bucket {
            provider: "r2".into(),
            name: required("TL_R2_BUCKET")?,
            account_id: setting("TL_R2_ACCOUNT_ID")?,
            endpoint: setting("TL_R2_ENDPOINT")?,
            region: None,
        }
        .open(
            BucketKeys {
                access_key_id: required("TL_R2_ACCESS_KEY_ID")?,
                secret_access_key: required("TL_R2_SECRET_ACCESS_KEY")?,
                session_token: setting("TL_R2_SESSION_TOKEN")?,
            },
            concurrency,
            limit,
        )
    }
    fn check(&self, bytes: u64) -> Result<()> {
        if bytes > self.limit {
            return Err(invalid("R2 transfer exceeds byte limit"));
        }
        Ok(())
    }

    fn object_url(&self, key: &str) -> Result<Url> {
        let mut url = self.bucket.clone();
        if key.len() > 1024 {
            return Err(invalid("R2 key too long"));
        }
        url.path_segments_mut().map_err(|_| invalid("R2 path"))?.extend(repo_path(key)?.split('/'));
        Ok(url)
    }

    async fn request(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, &str)],
        mut headers: HeaderMap,
        body: &[u8],
    ) -> Result<Reply> {
        let mut url = if key.is_empty() && method == Method::GET && query.contains(&("list-type", "2")) {
            self.bucket.clone()
        } else {
            self.object_url(key)?
        };
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let permit = self.slots.clone().acquire_owned().await.map_err(runtime)?;
        self.authorize(&method, &mut url, &mut headers, Some(body))?;
        let mut req = self.client.request(method.clone(), url).headers(headers);
        if !body.is_empty() {
            req = req.body(body.to_vec());
        }
        let response = req.send().await.map_err(|e| {
            if e.is_timeout() { runtime("R2 request timed out") } else { runtime("R2 request failed") }
        })?;
        match response.status().as_u16() {
            200..=299 => Ok(Reply { response, _permit: permit }),
            404 if method == Method::HEAD => Err(Error::NotFound(key.into())),
            404 if matches!(method, Method::GET | Method::DELETE) && !key.is_empty() => {
                // A missing bucket or a proxy error must not invalidate every
                // catalog location in this pack. Require a definite missing key.
                #[derive(serde::Deserialize)]
                enum Failure {
                    Error {
                        #[serde(rename = "Code")]
                        code: String,
                    },
                }
                let body = Reply { response, _permit: permit }.body(64 << 10).await?;
                let upload = query.iter().any(|(label, _)| *label == "uploadId");
                match decode(&body) {
                    Ok(Failure::Error { code })
                        if match (method, upload) {
                            (Method::DELETE, true) => code == "NoSuchUpload",
                            (Method::DELETE, false) => matches!(code.as_str(), "NoSuchKey" | "NoSuchVersion"),
                            _ => code == "NoSuchKey",
                        } =>
                    {
                        Err(Error::NotFound(key.into()))
                    }
                    _ => Err(runtime("R2 request failed, check account and bucket")),
                }
            }
            404 => Err(runtime("R2 resource not found, check account, bucket and upload")),
            412 => Err(Error::PlanStale),
            401 | 403 => Err(runtime(
                "R2 access denied, check bucket and credentials. Restart the local host after rotating keys",
            )),
            status => Err(runtime(format!("R2 returned HTTP {status}"))),
        }
    }

    fn authorize(
        &self,
        method: &Method,
        url: &mut Url,
        headers: &mut HeaderMap,
        body: Option<&[u8]>,
    ) -> Result<()> {
        let mut settings = SigningSettings::default();
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        if body.is_some() {
            settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        } else {
            settings.signature_location = aws_sigv4::http_request::SignatureLocation::QueryParams;
            settings.expires_in = Some(Duration::from_secs(900));
        }
        let identity = self.credentials.clone().into();
        let failure = || runtime("cannot sign R2 request");
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.region)
            .name("s3")
            .time(SystemTime::now())
            .settings(settings)
            .build()
            .map_err(|_| failure())?
            .into();
        let fields = headers
            .iter()
            .map(|(name, value)| Ok((name.as_str(), value.to_str().map_err(|_| failure())?)))
            .collect::<Result<Vec<_>>>()?;
        let req = SignableRequest::new(
            method.as_str(),
            url.as_str(),
            fields.into_iter(),
            body.map_or(SignableBody::UnsignedPayload, SignableBody::Bytes),
        )
        .map_err(|_| failure())?;
        let (instructions, _) = sign(req, &params).map_err(|_| failure())?.into_parts();
        if !instructions.params().is_empty() {
            url.query_pairs_mut().extend_pairs(instructions.params());
        }
        for (name, value) in instructions.headers() {
            let name = header::HeaderName::from_bytes(name.as_bytes()).map_err(|_| failure())?;
            let mut value = HeaderValue::from_str(value).map_err(|_| failure())?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok(())
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    // A reply must contain exactly one complete document. In particular a
    // partial NoSuchKey or a second error cannot establish generation loss.
    let malformed = || runtime("invalid R2 XML response");
    let xml = std::str::from_utf8(bytes).map_err(|_| malformed())?;
    let mut reader = quick_xml::de::Deserializer::from_str(xml.trim());
    let result = T::deserialize(&mut reader).map_err(|_| malformed())?;
    if !reader.is_empty() {
        return Err(malformed());
    }
    Ok(result)
}

fn condition(guard: &Condition) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    match guard {
        Condition::Any => {}
        Condition::Match(tag) => {
            headers.insert(header::IF_MATCH, tag_value(tag)?);
        }
        Condition::Absent => {
            headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
    }
    Ok(headers)
}

struct Reply {
    response: reqwest::Response,
    _permit: OwnedSemaphorePermit,
}
impl Reply {
    fn etag(&self) -> Result<String> {
        let tag = self
            .response
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| runtime("missing R2 ETag"))?;
        tag_value(tag)?;
        Ok(tag.to_owned())
    }
    fn modified(&self) -> Result<u64> {
        let h = self.response.headers();
        let date = h
            .get(header::LAST_MODIFIED)
            .or_else(|| h.get(header::DATE))
            .and_then(|v| v.to_str().ok())
            .and_then(|s| httpdate::parse_http_date(s).ok())
            .ok_or(Error::PlanStale)?;
        Ok(date.duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs())
    }
    async fn body(mut self, limit: usize) -> Result<Vec<u8>> {
        let n = self.response.content_length().unwrap_or(0);
        if n > limit as u64 {
            return Err(runtime("oversized R2 response"));
        }
        let mut bytes = Vec::with_capacity(n as usize);
        while let Some(chunk) = self.response.chunk().await.map_err(|_| runtime("incomplete R2 response"))? {
            if chunk.len() > limit - bytes.len() {
                return Err(runtime("oversized R2 response"));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}
