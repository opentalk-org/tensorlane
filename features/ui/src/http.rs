//! The page's HTTP/1.1: one request per connection, on 127.0.0.1 only. A request must name
//! this server in `Host` (so a page on another site cannot reach it through DNS
//! rebinding) and carry the token printed at start: `?t=` for the page, `X-Fg-Token` for
//! its data requests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::RecordBatch;
use fg_core::{Error, Result};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::Backend;

const PAGE: &str = include_str!("page.html");
/// elkjs 0.9.3 (EPL-2.0, `vendor/elkjs/LICENSE.md`), the layout the page runs.
const ELK: &str = include_str!("../vendor/elkjs/elk.bundled.js");
const MAX_HEAD: usize = 16 << 10;
const MAX_BODY: usize = 64 << 10;
/// Rows a `/sql` answer carries at most; the page's queries ask for fewer.
const MAX_ROWS: usize = 1000;
const CONNECTIONS: usize = 32;
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// 32 hex digits from the OS's random source.
pub fn token() -> Result<String> {
    let mut bytes = [0u8; 16];
    std::io::Read::read_exact(&mut std::fs::File::open("/dev/urandom")?, &mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Answer requests on `listener` until the process ends.
/// Who reaches the server, which decides the `Host` names it answers.
pub enum Reach {
    /// This machine only: `Host` must be `127.0.0.1:<port>` or `localhost:<port>`, so a
    /// page on another site cannot reach it through DNS rebinding.
    Loopback,
    /// Other machines, under any name they use for this one: the token alone guards it.
    Network,
}

pub async fn serve(
    listener: TcpListener,
    backend: Arc<dyn Backend>,
    token: String,
    reach: Reach,
) -> Result<()> {
    let port = listener.local_addr()?.port();
    let hosts: Arc<Option<[String; 2]>> = Arc::new(match reach {
        Reach::Loopback => Some([format!("127.0.0.1:{port}"), format!("localhost:{port}")]),
        Reach::Network => None,
    });
    let token = Arc::new(token);
    let limit = Arc::new(Semaphore::new(CONNECTIONS));
    loop {
        let (stream, _) = listener.accept().await?;
        let permit = limit
            .clone()
            .acquire_owned()
            .await
            .map_err(Error::storage)?;
        let (backend, token, hosts) = (backend.clone(), token.clone(), hosts.clone());
        tokio::spawn(async move {
            let _permit = permit;
            let _ = connection(
                stream,
                &*backend,
                &token,
                hosts.as_ref().as_ref().map(|h| &h[..]),
            )
            .await;
        });
    }
}

struct Request {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    host: Option<String>,
    token: Option<String>,
    body: Vec<u8>,
}

impl Request {
    fn param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

struct Response {
    status: &'static str,
    kind: &'static str,
    body: Vec<u8>,
}

impl Response {
    fn json(status: &'static str, v: &Value) -> Response {
        Response {
            status,
            kind: "application/json",
            body: v.to_string().into_bytes(),
        }
    }

    fn error(status: &'static str, message: &str) -> Response {
        Response::json(status, &json!({"error": message}))
    }
}

async fn connection(
    mut stream: TcpStream,
    backend: &dyn Backend,
    token: &str,
    hosts: Option<&[String]>,
) -> Result<()> {
    let r = match tokio::time::timeout(READ_TIMEOUT, read_request(&mut stream)).await {
        Ok(Ok(req)) => respond(&req, backend, token, hosts).await,
        Ok(Err(e)) => Response::error("400 Bad Request", &e.to_string()),
        Err(_) => return Ok(()),
    };
    let head = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\n\
         X-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; \
         script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'\r\n\
         Connection: close\r\n\r\n",
        r.status,
        r.kind,
        r.body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(&r.body).await?;
    stream.shutdown().await?;
    Ok(())
}

async fn read_request(stream: &mut TcpStream) -> Result<Request> {
    let mut buf = Vec::new();
    let end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i;
        }
        if buf.len() > MAX_HEAD {
            return Err(Error::Definition("request head too large".into()));
        }
        let mut chunk = [0u8; 4096];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(Error::Definition(
                "connection closed in the request head".into(),
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut first = lines.next().unwrap_or("").split(' ');
    let method = first.next().unwrap_or("").to_string();
    let target = first.next().unwrap_or("");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut req = Request {
        method,
        path: path.to_string(),
        query: query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (decode(k), decode(v))
            })
            .collect(),
        host: None,
        token: None,
        body: vec![],
    };
    let mut length = 0;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let value = value.trim();
        match name.trim().to_ascii_lowercase().as_str() {
            "host" => req.host = Some(value.to_string()),
            "x-fg-token" => req.token = Some(value.to_string()),
            "content-length" => {
                length = value
                    .parse()
                    .map_err(|_| Error::Definition("bad Content-Length".into()))?;
            }
            _ => {}
        }
    }
    if length > MAX_BODY {
        return Err(Error::Definition("request body too large".into()));
    }
    let mut body = buf[end + 4..].to_vec();
    while body.len() < length {
        let mut chunk = vec![0u8; length - body.len()];
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(Error::Definition(
                "connection closed in the request body".into(),
            ));
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(length);
    req.body = body;
    Ok(req)
}

/// `%XX` escapes and `+` of a query string.
fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                match std::str::from_utf8(&b[i + 1..i + 3])
                    .ok()
                    .and_then(|h| u8::from_str_radix(h, 16).ok())
                {
                    Some(v) => {
                        out.push(v);
                        i += 2;
                    }
                    None => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

async fn respond(
    req: &Request,
    backend: &dyn Backend,
    token: &str,
    hosts: Option<&[String]>,
) -> Response {
    if let Some(hosts) = hosts
        && !req.host.as_ref().is_some_and(|h| hosts.contains(h))
    {
        return Response::error("403 Forbidden", "unknown Host");
    }
    if req.method == "GET" && req.path == "/elk.js" {
        return Response {
            status: "200 OK",
            kind: "text/javascript; charset=utf-8",
            body: ELK.as_bytes().to_vec(),
        };
    }
    let page = req.method == "GET" && req.path == "/";
    let given = match page {
        true => req.param("t"),
        false => req.token.as_deref(),
    };
    if given != Some(token) {
        return Response::error("403 Forbidden", "missing or wrong token");
    }
    let job = req
        .param("job")
        .filter(|j| !j.is_empty())
        .map(str::to_string);
    let answer = match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => {
            return Response {
                status: "200 OK",
                kind: "text/html; charset=utf-8",
                body: PAGE.as_bytes().to_vec(),
            };
        }
        ("GET", "/graph") => backend.graph(job).await,
        ("GET", "/progress") => match job {
            Some(j) => backend.progress(j).await,
            None => return Response::error("400 Bad Request", "progress needs ?job="),
        },
        ("POST", "/sql") => sql(&req.body, backend).await,
        ("GET", "/storage") => backend.storage().await,
        ("GET", "/sample") => {
            let table = req.param("table").unwrap_or("").to_string();
            let columns = req
                .param("columns")
                .filter(|c| !c.is_empty())
                .map(|c| c.split(',').map(str::to_string).collect());
            backend.sample(table, columns).await
        }
        ("GET", "/sizes") => {
            let tables = req.param("tables").unwrap_or("");
            let tables = tables.split(',').filter(|t| !t.is_empty());
            backend.sizes(tables.map(str::to_string).collect()).await
        }
        ("GET", "/source") => match job {
            Some(j) => source(backend, &j, req.param("names").unwrap_or("")).await,
            None => return Response::error("400 Bad Request", "source needs ?job="),
        },
        _ => return Response::error("404 Not Found", "no such path"),
    };
    match answer {
        Ok(v) => Response::json("200 OK", &v),
        Err(e) => Response::error("500 Internal Server Error", &e.to_string()),
    }
}

/// `{"defs": [{"name", "file", "qualname"}], "files": {path: text}}`: for each of `names`
/// (`module.qualname`, as `fg.ops.reaches` names them) found in `job`'s code bundle
/// (`fg.jobs.bundle`), the file defining it; null without a bundle. Names of packages and
/// of code outside the bundle are left out.
async fn source(backend: &dyn Backend, job: &str, names: &str) -> Result<Value> {
    let batches = backend
        .sql(
            format!(
                "SELECT bundle FROM fg.jobs WHERE id = '{}'",
                job.replace('\'', "''")
            ),
            Value::Null,
        )
        .await?;
    let (rows, _) = to_json(&batches)?;
    let Some(bundle) = rows[0]["bundle"].as_str().filter(|b| !b.is_empty()) else {
        return Ok(Value::Null);
    };
    let tar = backend.blob(bundle.to_string()).await?;
    let files = tar_files(&tar);
    let (mut defs, mut texts) = (vec![], serde_json::Map::new());
    for name in names.split(',').filter(|n| !n.is_empty()) {
        if let Some((file, qualname)) = defining(&files, name) {
            texts.insert(file.clone(), json!(String::from_utf8_lossy(files[&file])));
            defs.push(json!({"name": name, "file": file, "qualname": qualname}));
        }
    }
    Ok(json!({"defs": defs, "files": texts}))
}

/// The file of `files` defining `name` and the qualname in it: the longest module prefix of
/// `name` that is a file, at the root or under a directory of it (a module imported from
/// `tests/` has a shorter name).
fn defining(files: &BTreeMap<String, &[u8]>, name: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = name.split('.').collect();
    for i in (1..=parts.len()).rev() {
        let module = parts[..i].join("/");
        for file in [format!("{module}.py"), format!("{module}/__init__.py")] {
            let found = files.contains_key(&file).then(|| file.clone()).or_else(|| {
                files
                    .keys()
                    .find(|p| {
                        p.strip_suffix(file.as_str())
                            .is_some_and(|d| d.ends_with('/'))
                    })
                    .cloned()
            });
            if let Some(path) = found {
                return Some((path, parts[i..].join(".")));
            }
        }
    }
    None
}

/// The regular files of a ustar archive (what `fieldgraph.workers.bundle` writes), by path.
fn tar_files(tar: &[u8]) -> BTreeMap<String, &[u8]> {
    let mut out = BTreeMap::new();
    let mut at = 0;
    while at + 512 <= tar.len() && tar[at] != 0 {
        let h = &tar[at..at + 512];
        let text = |r: std::ops::Range<usize>| {
            String::from_utf8_lossy(&h[r])
                .trim_end_matches('\0')
                .to_string()
        };
        let size = usize::from_str_radix(text(124..136).trim(), 8).unwrap_or(0);
        let (prefix, name) = (text(345..500), text(0..100));
        let path = match prefix.is_empty() {
            true => name,
            false => format!("{prefix}/{name}"),
        };
        let body = at + 512;
        if matches!(h[156], b'0' | 0) && body + size <= tar.len() {
            out.insert(path, &tar[body..body + size]);
        }
        at = body + size.div_ceil(512) * 512;
    }
    out
}

/// `{"query", "params"}` → `{"rows": [...], "truncated"}`, rows as JSON objects.
async fn sql(body: &[u8], backend: &dyn Backend) -> Result<Value> {
    let v: Value = serde_json::from_slice(body).map_err(Error::protocol)?;
    let query = v["query"]
        .as_str()
        .ok_or_else(|| Error::Definition("sql needs a \"query\"".into()))?;
    let batches = backend.sql(query.to_string(), v["params"].clone()).await?;
    let (rows, truncated) = to_json(&batches)?;
    Ok(json!({"rows": rows, "truncated": truncated}))
}

fn to_json(batches: &[RecordBatch]) -> Result<(Value, bool)> {
    let mut left = MAX_ROWS;
    let mut truncated = false;
    let mut w = arrow::json::ArrayWriter::new(Vec::new());
    for b in batches {
        if left == 0 {
            truncated |= b.num_rows() > 0;
            continue;
        }
        let take = b.num_rows().min(left);
        truncated |= take < b.num_rows();
        w.write(&b.slice(0, take)).map_err(Error::storage)?;
        left -= take;
    }
    w.finish().map_err(Error::storage)?;
    let bytes = w.into_inner();
    let rows = match bytes.is_empty() {
        true => json!([]),
        false => serde_json::from_slice(&bytes).map_err(Error::protocol)?,
    };
    Ok((rows, truncated))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_reads_escapes_and_plus() {
        assert_eq!(decode("job-1%2Fa+b"), "job-1/a b");
        assert_eq!(decode("100%"), "100%");
        assert_eq!(decode("%zz"), "%zz");
    }

    #[test]
    fn tokens_are_32_hex_and_differ() {
        let (a, b) = (token().unwrap(), token().unwrap());
        assert_eq!(a.len(), 32);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(a, b);
    }
}
