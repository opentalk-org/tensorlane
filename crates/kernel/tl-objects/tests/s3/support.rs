//! In-memory S3 server over real HTTP. It recomputes every SigV4 signature from the received bytes.
use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Request, Response, service::service_fn};
use hyper_util::rt::TokioIo;
use md5::Md5;
use sha2::{Digest, Sha256};
use tl_objects::{Credentials, S3Objects, S3ObjectsConfig, SharedCredentialsProvider};
use tokio::net::TcpListener;

pub const DATE: &str = "Fri, 13 Feb 2009 23:31:30 GMT";
const SECRET: &str = "secret";

/// Applied to the next request that matches the method.
pub enum Fault {
    /// Reply with this status and do nothing.
    Status(&'static str, u16),
    /// Apply the request, then close the connection without a reply.
    LostReply(&'static str),
    /// Reply 200 with this document and do nothing.
    Body(&'static str, Bytes),
}

#[derive(Clone, Debug)]
pub struct Seen {
    pub method: String,
    pub path: String,
    pub query: BTreeMap<String, String>,
    pub headers: BTreeMap<String, String>,
    pub body: Bytes,
}

#[derive(Default)]
pub struct Bucket {
    pub objects: BTreeMap<String, (Bytes, u64)>,
    pub uploads: BTreeMap<String, BTreeMap<u64, Bytes>>,
    pub seen: Vec<Seen>,
    pub faults: VecDeque<Fault>,
    pub gcs: bool,
    /// Keys whose deletes fail with a code this many more times.
    pub undeletable: BTreeMap<String, (u32, &'static str)>,
    /// ETags of objects uploaded in parts.
    multipart_etags: BTreeMap<String, String>,
    clock: u64,
}

#[derive(Clone)]
pub struct Server {
    pub bucket: Arc<Mutex<Bucket>>,
    pub endpoint: String,
}

type Reply = (u16, Vec<(&'static str, String)>, Bytes);

impl Server {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let bucket = Arc::new(Mutex::new(Bucket::default()));
        let shared = bucket.clone();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let bucket = shared.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| handle(bucket.clone(), request));
                    // A deliberately lost reply ends the connection with an error.
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        Self { bucket, endpoint }
    }

    pub fn config(&self) -> S3ObjectsConfig {
        let keys = Credentials::new("AKID", SECRET, Some("session".into()), None, "test");
        let mut config =
            S3ObjectsConfig::new(&self.endpoint, "bkt", "auto", SharedCredentialsProvider::new(keys));
        config.prefix = "team/proj".into();
        config
    }

    pub fn store(&self) -> S3Objects {
        S3Objects::new(self.config()).unwrap()
    }

    pub fn fault(&self, fault: Fault) {
        self.bucket.lock().unwrap().faults.push_back(fault);
    }

    /// Requests since the last call.
    pub fn seen(&self) -> Vec<Seen> {
        std::mem::take(&mut self.bucket.lock().unwrap().seen)
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.bucket.lock().unwrap().objects.get(&format!("team/proj/{key}")).map(|(data, _)| data.clone())
    }
}

async fn handle(
    bucket: Arc<Mutex<Bucket>>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::io::Error> {
    let (parts, body) = request.into_parts();
    let body = body.collect().await.map_err(std::io::Error::other)?.to_bytes();
    let headers: BTreeMap<String, String> =
        parts.headers.iter().map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_owned())).collect();
    let raw_query = parts.uri.query().unwrap_or("");
    assert_signed(parts.method.as_str(), parts.uri.path(), raw_query, &headers, &body);
    let pair = |pair: &str| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (name.to_owned(), decode(value))
    };
    let query = raw_query.split('&').filter(|p| !p.is_empty()).map(pair).collect();
    let seen =
        Seen { method: parts.method.to_string(), path: decode(parts.uri.path()), query, headers, body };
    let mut bucket = bucket.lock().unwrap();
    bucket.seen.push(seen.clone());
    let hit = bucket.faults.iter().position(|fault| match fault {
        Fault::Status(method, _) | Fault::LostReply(method) | Fault::Body(method, _) => {
            *method == seen.method
        }
    });
    let (status, extra, body) = match hit.and_then(|at| bucket.faults.remove(at)) {
        Some(Fault::Status(_, status)) => (status, vec![("retry-after", "0".into())], Bytes::new()),
        Some(Fault::Body(_, body)) => (200, vec![], body),
        Some(Fault::LostReply(_)) => {
            bucket.apply(&seen);
            return Err(std::io::Error::other("lost reply"));
        }
        None => bucket.apply(&seen),
    };
    let mut response = Response::builder().status(status).header("date", DATE);
    for (name, value) in extra {
        response = response.header(name, value);
    }
    Ok::<_, Infallible>(response.body(Full::new(body)).unwrap()).map_err(|e| match e {})
}

pub fn error(code: &str) -> Bytes {
    format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>m</Message></Error>").into()
}

/// Hashes the length and both ends, since unoptimized SHA-256 over whole bodies dominates the suite.
fn etag(data: &[u8]) -> String {
    let edge = data.len().min(4096);
    let sample = [&data.len().to_le_bytes(), &data[..edge], &data[data.len() - edge..]].concat();
    format!("\"{}\"", &hex::encode(Sha256::digest(sample))[..32])
}

fn between<'a>(text: &'a str, open: &str, close: &str) -> Vec<&'a str> {
    text.split(open).skip(1).map(|rest| rest.split(close).next().unwrap()).collect()
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

impl Bucket {
    fn apply(&mut self, seen: &Seen) -> Reply {
        let key = seen.path.strip_prefix("/bkt").unwrap().trim_start_matches('/').to_owned();
        let query = |name: &str| seen.query.get(name).map(String::as_str);
        let text = std::str::from_utf8(&seen.body).unwrap_or("");
        let none = Bytes::new;
        match (seen.method.as_str(), key.as_str()) {
            ("POST", "") => {
                assert!(query("delete").is_some());
                let keys = between(text, "<Key>", "</Key>");
                assert!(keys.len() <= 1000);
                let mut failed = String::new();
                for key in keys.into_iter().map(unescape) {
                    match self.undeletable.get_mut(&key) {
                        Some((left, code)) if *left > 0 => {
                            *left -= 1;
                            failed +=
                                &format!("<Error><Key>{key}</Key><Code>{code}</Code><Message/></Error>");
                        }
                        _ => drop(self.objects.remove(&key)),
                    }
                }
                (200, vec![], format!("<DeleteResult>{failed}</DeleteResult>").into())
            }
            ("GET", "") => self.list(seen),
            ("POST", _) if query("uploads").is_some() => {
                self.clock += 1;
                let id = format!("up/{}+", self.clock);
                self.uploads.insert(id.clone(), BTreeMap::new());
                let body = format!(
                    "<InitiateMultipartUploadResult><Bucket>bkt</Bucket><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                );
                (200, vec![], body.into())
            }
            ("POST", _) => {
                if self.gcs && seen.headers.keys().any(|name| name.contains("if-")) {
                    return (400, vec![], error("NotImplemented"));
                }
                if let Some(refused) = self.precondition(seen, &key) {
                    return refused;
                }
                let Some(parts) = self.uploads.remove(query("uploadId").unwrap()) else {
                    return (404, vec![], error("NoSuchUpload"));
                };
                let numbers: Vec<u64> = between(text, "<PartNumber>", "</PartNumber>")
                    .iter()
                    .map(|n| n.parse().unwrap())
                    .collect();
                assert_eq!(numbers, parts.keys().copied().collect::<Vec<_>>());
                let etags: Vec<_> = between(text, "<ETag>", "</ETag>").into_iter().map(unescape).collect();
                assert_eq!(etags, parts.values().map(|p| etag(p)).collect::<Vec<_>>());
                let data = Bytes::from(parts.values().flat_map(|p| p.to_vec()).collect::<Vec<_>>());
                let digests: Vec<u8> =
                    etags.iter().flat_map(|e| hex::decode(e.trim_matches('"')).unwrap()).collect();
                let tag = format!("\"{}-{}\"", hex::encode(Md5::digest(digests)), parts.len());
                let mut headers = self.store(key.clone(), data);
                self.multipart_etags.insert(key, tag.clone());
                // As documented for GCS.
                headers.retain(|(name, _)| *name != "x-goog-generation");
                let tag = tag.replace('"', "&quot;");
                (
                    200,
                    headers,
                    format!(
                        "<CompleteMultipartUploadResult><ETag>{tag}</ETag></CompleteMultipartUploadResult>"
                    )
                    .into(),
                )
            }
            ("PUT", _) => {
                if let Some(id) = query("uploadId") {
                    let number = query("partNumber").unwrap().parse().unwrap();
                    let Some(parts) = self.uploads.get_mut(id) else {
                        return (404, vec![], error("NoSuchUpload"));
                    };
                    parts.insert(number, seen.body.clone());
                    return (200, vec![("etag", etag(&seen.body))], none());
                }
                if let Some(refused) = self.precondition(seen, &key) {
                    return refused;
                }
                let headers = self.store(key, seen.body.clone());
                (200, headers, none())
            }
            ("DELETE", _) => {
                self.uploads.remove(query("uploadId").unwrap());
                (204, vec![], none())
            }
            ("GET" | "HEAD", _) => {
                let Some((data, _)) = self.objects.get(&key).cloned() else {
                    return (404, vec![], if seen.method == "GET" { error("NoSuchKey") } else { none() });
                };
                if let Some(refused) = self.precondition(seen, &key) {
                    return refused;
                }
                let mut headers = self.version(&key);
                if seen.method == "HEAD" {
                    headers.push(("content-length", data.len().to_string()));
                    return (200, headers, none());
                }
                let Some(range) = seen.headers.get("range") else { return (200, headers, data) };
                let (start, last) = range.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                let (start, last): (usize, usize) = (start.parse().unwrap(), last.parse().unwrap());
                if start >= data.len() {
                    return (
                        416,
                        vec![("content-range", format!("bytes */{}", data.len()))],
                        error("InvalidRange"),
                    );
                }
                let last = last.min(data.len() - 1);
                headers.push(("content-range", format!("bytes {start}-{last}/{}", data.len())));
                (206, headers, data.slice(start..=last))
            }
            other => panic!("unexpected request {other:?}"),
        }
    }

    fn store(&mut self, key: String, data: Bytes) -> Vec<(&'static str, String)> {
        self.clock += 1;
        self.multipart_etags.remove(&key);
        self.objects.insert(key.clone(), (data, self.clock));
        self.version(&key)
    }

    fn version(&self, key: &str) -> Vec<(&'static str, String)> {
        let (data, generation) = &self.objects[key];
        let tag = self.multipart_etags.get(key).cloned().unwrap_or_else(|| etag(data));
        let mut headers = vec![("etag", tag)];
        if self.gcs {
            headers.push(("x-goog-generation", generation.to_string()));
        }
        headers
    }

    fn precondition(&self, seen: &Seen, key: &str) -> Option<Reply> {
        let current = self.objects.get(key);
        let holds = |name: &str| match (name, seen.headers.get(name)) {
            (_, None) => true,
            ("if-none-match", Some(_)) => current.is_none(),
            ("if-match", Some(tag)) => current.is_some() && self.version(key)[0].1 == *tag,
            (_, Some(generation)) => current.map_or(0, |(_, g)| *g).to_string() == *generation,
        };
        let all = ["if-none-match", "if-match", "x-goog-if-generation-match"].into_iter().all(holds);
        (!all).then(|| (412, vec![], error("PreconditionFailed")))
    }

    fn list(&self, seen: &Seen) -> Reply {
        let query = |name: &str| seen.query.get(name).map_or("", String::as_str);
        assert_eq!(query("list-type"), "2");
        let after = query("start-after").max(query("continuation-token"));
        let limit: usize = query("max-keys").parse().unwrap();
        let mut keys = self
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with(query("prefix")) && key.as_str() > after)
            .peekable();
        let page: Vec<_> = keys.by_ref().take(limit).collect();
        let more = keys.peek().is_some();
        let item = |(key, (data, _)): &(&String, &(Bytes, u64))| {
            format!(
                "<Contents><Key>{}</Key><LastModified>2009-02-13T23:31:30.123Z</LastModified><ETag>x</ETag><Size>{}</Size></Contents>",
                key.replace('&', "&amp;"),
                data.len()
            )
        };
        let items: String = page.iter().map(item).collect();
        let next = page.last().filter(|_| more).map_or(String::new(), |(key, _)| {
            format!("<NextContinuationToken>{}</NextContinuationToken>", key.replace('&', "&amp;"))
        });
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bkt</Name><IsTruncated>{more}</IsTruncated>{next}{items}</ListBucketResult>"
        );
        (200, vec![], body.into())
    }
}

fn decode(text: &str) -> String {
    let (mut out, bytes) = (Vec::new(), text.as_bytes());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            out.push(u8::from_str_radix(&text[at + 1..at + 3], 16).unwrap());
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

fn hmac(key: &[u8], data: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Recompute the AWS4-HMAC-SHA256 signature from the request as received.
fn assert_signed(method: &str, path: &str, query: &str, headers: &BTreeMap<String, String>, body: &[u8]) {
    let authorization = &headers["authorization"];
    let field = |name: &str| between(authorization, name, ",")[0];
    let (scope, signed) = (field("Credential=AKID/"), field("SignedHeaders="));
    let payload = &headers["x-amz-content-sha256"];
    if payload != "UNSIGNED-PAYLOAD" {
        assert_eq!(*payload, hex::encode(Sha256::digest(body)));
    }
    assert_eq!(headers["x-amz-security-token"], "session");
    for name in headers.keys().filter(|n| n.starts_with("x-") || n.starts_with("if-") || *n == "range") {
        assert!(signed.split(';').any(|s| s == name), "{name} is not signed");
    }
    let canonical_headers: String =
        signed.split(';').map(|n| format!("{n}:{}\n", headers[n].trim())).collect();
    let mut pairs: Vec<&str> = query.split('&').filter(|p| !p.is_empty()).collect();
    pairs.sort_unstable();
    let canonical = [method, path, &pairs.join("&"), &canonical_headers, signed, payload].join("\n");
    let digest = hex::encode(Sha256::digest(canonical));
    let to_sign = ["AWS4-HMAC-SHA256", &headers["x-amz-date"], scope, &digest].join("\n");
    let key = scope.split('/').fold(format!("AWS4{SECRET}").into_bytes(), |key, part| hmac(&key, part));
    assert_eq!(field("Signature="), hex::encode(hmac(&key, &to_sign)), "{method} {path}?{query}");
}
