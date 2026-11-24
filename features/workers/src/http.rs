//! A minimal HTTP/1.1 client for the container APIs the node runtime calls (Docker Engine
//! over its Unix socket, the Kubernetes API over TCP or TLS). One request per connection.

use std::sync::Arc;

use fg_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub struct Response {
    pub status: u16,
    pub body: String,
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut s: S,
    method: &str,
    host: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Option<&serde_json::Value>,
) -> Result<Response> {
    let payload = body.map(|b| b.to_string()).unwrap_or_default();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
    }
    req.push_str(&format!(
        "Content-Length: {}\r\n\r\n{payload}",
        payload.len()
    ));
    s.write_all(req.as_bytes()).await?;
    s.flush().await?;
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).await?;
    let text = String::from_utf8_lossy(&raw);
    let (head, rest) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| Error::Worker("malformed HTTP response".into()))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Worker(format!("bad HTTP status line {head:?}")))?;
    let chunked = head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked");
    let body = if chunked {
        dechunk(rest)
    } else {
        rest.to_string()
    };
    Ok(Response { status, body })
}

fn dechunk(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some((size, tail)) = rest.split_once("\r\n") {
        let Ok(n) = usize::from_str_radix(size.trim(), 16) else {
            break;
        };
        if n == 0 || tail.len() < n {
            break;
        }
        out.push_str(&tail[..n]);
        rest = tail[n..].trim_start_matches("\r\n");
    }
    out
}

/// A request over a Unix socket.
pub async fn unix(
    socket: &str,
    method: &str,
    path: &str,
    body: Option<&serde_json::Value>,
) -> Result<Response> {
    let s = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|e| Error::Worker(format!("connecting to {socket}: {e}")))?;
    exchange(s, method, "localhost", path, &[], body).await
}

/// A request to `base` (`http://host:port` or `https://host:port`).
pub async fn tcp(
    base: &str,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Option<&serde_json::Value>,
    tls: Option<Arc<rustls::ClientConfig>>,
) -> Result<Response> {
    let (secure, hostport) = match base.split_once("://") {
        Some(("https", h)) => (true, h),
        Some(("http", h)) => (false, h),
        _ => return Err(Error::Worker(format!("bad API URL {base:?}"))),
    };
    let hostport = hostport.trim_end_matches('/');
    let host = hostport
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(hostport);
    let tcp = tokio::net::TcpStream::connect(hostport)
        .await
        .map_err(|e| Error::Worker(format!("connecting to {base}: {e}")))?;
    if secure {
        let tls = tls.ok_or_else(|| Error::Worker("https needs a TLS config".into()))?;
        let s = tokio_rustls::TlsConnector::from(tls)
            .connect(fg_protocol::transport::tls::server_name(host)?, tcp)
            .await
            .map_err(|e| Error::Worker(format!("TLS with {base}: {e}")))?;
        exchange(s, method, host, path, headers, body).await
    } else {
        exchange(tcp, method, host, path, headers, body).await
    }
}
