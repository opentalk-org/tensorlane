//! Request routing for the path-style S3 subset Tensorlane and the Python baselines use.
//! Signatures are not verified: the stub measures transfer, and clients still pay for signing.
use crate::faults::Faults;
use crate::record::{Log, Record, Sent, now_us, receive};
use crate::store::{Failure, Guard, Object, Store};
use crate::wire;
use bytes::Bytes;
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use std::collections::HashMap;
use std::sync::Arc;

pub struct State {
    pub store: Store,
    pub faults: Faults,
    pub log: Log,
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    cut: Option<usize>,
}

impl Reply {
    fn new(status: StatusCode, body: impl Into<Bytes>) -> Self {
        Self { status, headers: HeaderMap::new(), body: body.into(), cut: None }
    }

    fn xml(body: String) -> Self {
        let mut r = Self::new(StatusCode::OK, body);
        r.headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/xml"));
        r
    }

    fn fail(status: StatusCode, code: &str) -> Self {
        let mut r = Self::xml(wire::error(code));
        r.status = status;
        r
    }

    fn object(mut self, o: &Object) -> Self {
        self.headers.insert(header::ETAG, HeaderValue::from_str(&o.etag).unwrap());
        let date = httpdate::fmt_http_date(o.modified);
        self.headers.insert(header::LAST_MODIFIED, HeaderValue::from_str(&date).unwrap());
        self.headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        self
    }
}

fn failure(f: Failure) -> Reply {
    match f {
        Failure::NoSuchKey => Reply::fail(StatusCode::NOT_FOUND, "NoSuchKey"),
        Failure::NoSuchUpload => Reply::fail(StatusCode::NOT_FOUND, "NoSuchUpload"),
        Failure::Precondition => Reply::fail(StatusCode::PRECONDITION_FAILED, "PreconditionFailed"),
        Failure::InvalidPart => Reply::fail(StatusCode::BAD_REQUEST, "InvalidPart"),
        Failure::Storage => Reply::fail(StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
    }
}

fn guard(headers: &HeaderMap) -> Guard {
    let get = |h| headers.get(h).and_then(|v: &HeaderValue| v.to_str().ok());
    match (get(header::IF_NONE_MATCH), get(header::IF_MATCH)) {
        (Some("*"), _) => Guard::Absent,
        (_, Some(tag)) => Guard::Match(tag.into()),
        _ => Guard::Any,
    }
}

fn op(method: &Method, key: &str, q: &HashMap<String, String>, headers: &HeaderMap) -> &'static str {
    match (method.as_str(), key.is_empty()) {
        ("PUT", true) => "create_bucket",
        ("PUT", _) if q.contains_key("partNumber") => "upload_part",
        ("PUT", _) if headers.contains_key("x-amz-copy-source") => "copy",
        ("PUT", _) => "put",
        ("GET", true) => "list",
        ("GET", _) => "get",
        ("HEAD", true) => "head_bucket",
        ("HEAD", _) => "head",
        ("POST", _) if q.contains_key("uploads") => "create_multipart",
        ("POST", _) if q.contains_key("uploadId") => "complete_multipart",
        ("POST", true) if q.contains_key("delete") => "delete_objects",
        ("DELETE", _) if q.contains_key("uploadId") => "abort_multipart",
        ("DELETE", false) => "delete",
        _ => "unsupported",
    }
}

pub async fn handle(state: Arc<State>, conn: u64, req: Request<Incoming>) -> Result<Response<Sent>, std::io::Error> {
    let start_us = now_us();
    let path = wire::decode(req.uri().path());
    let (bucket, key) = path.trim_start_matches('/').split_once('/').unwrap_or((path.trim_start_matches('/'), ""));
    let (bucket, key) = (bucket.to_string(), key.to_string());
    let q = wire::query(req.uri().query());
    let method = req.method().clone();
    let headers = req.headers().clone();
    let op = op(&method, &key, &q, &headers);
    let class = if key.is_empty() { "bucket".into() } else { key.split('/').next().unwrap_or("").to_string() };
    let mut record = Record { op, method: method.to_string(), class, key: key.clone(), conn, start_us, ..Default::default() };
    let declared = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if state.faults.hold(method.as_str(), declared).await {
        record.fault = "held";
    }
    let throttled = state.faults.throttle(method.as_str(), &record.class);
    let cut = if throttled.is_none() && matches!(method, Method::PUT | Method::POST) {
        state.faults.cut(method.as_str())
    } else {
        None
    };
    let raw = match receive(req.into_body(), cut).await {
        Ok(b) => b,
        Err(e) => {
            record.fault = "reset";
            record.end_us = now_us();
            state.log.lock().unwrap().push(record);
            return Err(e);
        }
    };
    record.bytes_in = raw.len() as u64;
    let chunked = headers.get(header::CONTENT_ENCODING).is_some_and(|v| v.as_bytes().starts_with(b"aws-chunked"))
        || headers.get("x-amz-content-sha256").is_some_and(|v| v.as_bytes().starts_with(b"STREAMING-"));
    let body = if chunked { wire::unchunk(&raw) } else { Some(raw) };
    let reply = match (throttled, body) {
        (Some(why), _) => {
            record.fault = why;
            Reply::fail(StatusCode::SERVICE_UNAVAILABLE, "SlowDown")
        }
        (None, None) => Reply::fail(StatusCode::BAD_REQUEST, "IncompleteBody"),
        (None, Some(body)) => route(&state, op, &bucket, &key, &q, &headers, body, &mut record),
    };
    record.status = reply.status.as_u16();
    record.first_byte_us = now_us();
    let mut reply = reply;
    if method == Method::GET && reply.status.is_success() {
        reply.cut = state.faults.cut("GET");
        if reply.cut.is_some() {
            record.fault = "reset";
        }
    }
    let len = if method == Method::HEAD { reply.headers.get(header::CONTENT_LENGTH).cloned() } else { None };
    let mut response = Response::builder().status(reply.status);
    *response.headers_mut().unwrap() = reply.headers;
    let size = HeaderValue::from(reply.body.len());
    response.headers_mut().unwrap().insert(header::CONTENT_LENGTH, len.unwrap_or(size));
    let sent = Sent::new(if method == Method::HEAD { Bytes::new() } else { reply.body }, reply.cut, record, state.log.clone());
    Ok(response.body(sent).unwrap())
}

#[allow(clippy::too_many_arguments)]
fn route(
    state: &State,
    op: &str,
    bucket: &str,
    key: &str,
    q: &HashMap<String, String>,
    headers: &HeaderMap,
    body: Bytes,
    record: &mut Record,
) -> Reply {
    let store = &state.store;
    if op != "create_bucket" && !store.has_bucket(bucket) {
        return Reply::fail(StatusCode::NOT_FOUND, "NoSuchBucket");
    }
    match op {
        "create_bucket" => {
            store.create_bucket(bucket);
            Reply::new(StatusCode::OK, Bytes::new())
        }
        "head_bucket" => Reply::new(StatusCode::OK, Bytes::new()),
        "put" => match store.keep(body).and_then(|body| store.put(bucket, key, body, &guard(headers))) {
            Ok(o) => Reply::new(StatusCode::OK, Bytes::new()).object(&o),
            Err(f) => failure(f),
        },
        "copy" => {
            let source = wire::decode(headers["x-amz-copy-source"].to_str().unwrap_or(""));
            let (sb, sk) = source.trim_start_matches('/').split_once('/').unwrap_or(("", ""));
            match store.get(sb, sk) {
                Some(src) => match store.put(bucket, key, src.data, &guard(headers)) {
                    Ok(o) => Reply::xml(wire::copied(&o)).object(&o),
                    Err(f) => failure(f),
                },
                None => failure(Failure::NoSuchKey),
            }
        }
        "get" | "head" => {
            let Some(o) = store.get(bucket, key) else { return failure(Failure::NoSuchKey) };
            if let Some(tag) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok())
                && tag != o.etag
            {
                return failure(Failure::Precondition);
            }
            let len = o.data.len() as u64;
            let spec = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
            record.range = spec.is_some();
            let mut reply = match spec.map(|s| wire::range(s, len)) {
                Some(None) => return Reply::fail(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange"),
                Some(Some((a, b))) => {
                    let mut r = Reply::new(StatusCode::PARTIAL_CONTENT, o.data.slice(a as usize..b as usize));
                    let range = format!("bytes {a}-{}/{len}", b - 1);
                    r.headers.insert(header::CONTENT_RANGE, HeaderValue::from_str(&range).unwrap());
                    r
                }
                None => Reply::new(StatusCode::OK, o.data.clone()),
            }
            .object(&o);
            if op == "head" {
                reply.headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
            }
            reply
        }
        "list" => {
            let prefix = q.get("prefix").map_or("", String::as_str);
            let v2 = q.get("list-type").is_some_and(|t| t == "2");
            let after = q
                .get("continuation-token")
                .or_else(|| q.get("start-after"))
                .or_else(|| q.get("marker"))
                .map_or("", String::as_str);
            let max = q.get("max-keys").and_then(|m| m.parse().ok()).unwrap_or(1000).min(1000);
            let (items, truncated) = store.list(bucket, prefix, after, max);
            Reply::xml(wire::listing(bucket, prefix, &items, truncated, v2))
        }
        "delete" => {
            store.delete(bucket, key);
            Reply::new(StatusCode::NO_CONTENT, Bytes::new())
        }
        "delete_objects" => {
            let xml = String::from_utf8_lossy(&body);
            let keys: Vec<String> = wire::values(&xml, "Key").into_iter().map(wire::unescape).collect();
            keys.iter().for_each(|k| {
                store.delete(bucket, k);
            });
            Reply::xml(wire::deleted(&keys))
        }
        "create_multipart" => Reply::xml(wire::initiated(bucket, key, &store.begin(key))),
        "upload_part" => {
            let number = q.get("partNumber").and_then(|n| n.parse().ok()).unwrap_or(0);
            match store.part(&q["uploadId"], number, body) {
                Ok(tag) => {
                    let mut r = Reply::new(StatusCode::OK, Bytes::new());
                    r.headers.insert(header::ETAG, HeaderValue::from_str(&tag).unwrap());
                    r
                }
                Err(f) => failure(f),
            }
        }
        "complete_multipart" => {
            let xml = String::from_utf8_lossy(&body);
            let numbers = wire::values(&xml, "PartNumber");
            let tags = wire::values(&xml, "ETag");
            let parts: Vec<(u32, String)> = numbers
                .iter()
                .zip(&tags)
                .map(|(n, t)| (n.trim().parse().unwrap_or(0), wire::unescape(t.trim())))
                .collect();
            match store.complete(bucket, key, &q["uploadId"], &parts, &guard(headers)) {
                Ok(o) => Reply::xml(wire::completed(bucket, key, &o.etag)).object(&o),
                Err(f) => failure(f),
            }
        }
        "abort_multipart" => match store.abort(&q["uploadId"]) {
            true => Reply::new(StatusCode::NO_CONTENT, Bytes::new()),
            false => failure(Failure::NoSuchUpload),
        },
        _ => Reply::fail(StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
    }
}
