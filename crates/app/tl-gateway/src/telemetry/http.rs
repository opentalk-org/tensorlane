//! `GET /metrics` for Prometheus, and `GET /healthz`.
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tl_core::{Error, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use super::prometheus::{PROMETHEUS_CONTENT_TYPE, render_prometheus};
use crate::backend::GatewayBackend;
use crate::listener::{GatewayServer, listen};

const MAX_CONNECTIONS: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const REPORT_TIMEOUT: Duration = Duration::from_secs(10);
/// For a client to send its first request, and from each request until it has the answer and sends the next one.
/// Scrapers keep their connection for longer than their interval, which is a minute at most by default.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(150);
const PLAIN_TEXT: &str = "text/plain; charset=utf-8";

pub async fn serve_metrics<B: GatewayBackend>(
    addr: SocketAddr,
    tls: Option<TlsAcceptor>,
    backend: Arc<B>,
) -> Result<GatewayServer> {
    listen(addr, MAX_CONNECTIONS, move |stream, permit| {
        let (tls, backend) = (tls.clone(), backend.clone());
        async move {
            let _permit = permit;
            match tls {
                Some(tls) => {
                    if let Ok(Ok(stream)) = timeout(HANDSHAKE_TIMEOUT, tls.accept(stream)).await {
                        serve(stream, backend, REQUEST_TIMEOUT).await;
                    }
                }
                None => serve(stream, backend, REQUEST_TIMEOUT).await,
            }
        }
    })
    .await
}

pub(super) async fn serve<B: GatewayBackend>(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    backend: Arc<B>,
    patience: Duration,
) {
    let requested = Notify::new();
    let service = service_fn(|request| {
        requested.notify_one();
        let backend = backend.clone();
        async move { Ok::<_, Infallible>(respond(&*backend, &request).await) }
    });
    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    let silence = async { while timeout(patience, requested.notified()).await.is_ok() {} };
    // Both a slow and a broken connection just end.
    tokio::select! {
        _ = connection => {}
        () = silence => {}
    }
}

/// The token of `Authorization: Bearer <token>`.
fn bearer<T>(request: &Request<T>) -> Option<&str> {
    let (scheme, token) = request.headers().get(AUTHORIZATION)?.to_str().ok()?.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

async fn respond<T>(backend: &impl GatewayBackend, request: &Request<T>) -> Response<Full<Bytes>> {
    let mut content_type = PLAIN_TEXT;
    let (status, text) = match (request.method(), request.uri().path()) {
        (&Method::GET, "/healthz") => (StatusCode::OK, "ok\n".into()),
        (&Method::GET, "/metrics") => {
            match timeout(REPORT_TIMEOUT, backend.telemetry(bearer(request))).await {
                Ok(Ok(report)) => {
                    content_type = PROMETHEUS_CONTENT_TYPE;
                    (StatusCode::OK, render_prometheus(&report))
                }
                Ok(Err(error @ Error::PermissionDenied(_))) => {
                    (StatusCode::UNAUTHORIZED, format!("{error}\n"))
                }
                Ok(Err(error)) => (StatusCode::SERVICE_UNAVAILABLE, format!("{error}\n")),
                Err(_) => (StatusCode::GATEWAY_TIMEOUT, "telemetry snapshot timed out\n".into()),
            }
        }
        (&Method::GET, _) => (StatusCode::NOT_FOUND, "not found\n".into()),
        _ => (StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n".into()),
    };
    let mut response = Response::new(Full::new(Bytes::from(text)));
    *response.status_mut() = status;
    response.headers_mut().insert(CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}
