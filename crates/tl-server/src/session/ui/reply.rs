//! Complete answers of the Workbench's own routes, and its static files.
use super::{super::http::Body, assets, assets_ext};
use http_body_util::{BodyExt, Full};
use hyper::{Response, body::Bytes};
use serde_json::Value;

pub(crate) type HttpReply = std::result::Result<Response<Full<Bytes>>, hyper::http::Error>;

pub(crate) fn reply(code: u16, mime: &str, body: Bytes) -> HttpReply {
    const POLICY: &str = "default-src 'self'; script-src 'self' 'wasm-unsafe-eval'; \
        style-src 'self' 'unsafe-inline'; img-src data: blob:; media-src 'self' blob:; \
        frame-ancestors 'none'; base-uri 'none'";
    Response::builder()
        .status(code)
        .header("content-type", mime)
        .header("cache-control", "no-store")
        .header("x-content-type-options", "nosniff")
        .header("content-security-policy", POLICY)
        .body(Full::new(body))
}

/// A complete answer in the form that streams have too.
pub(super) fn streamed(answer: Response<Full<Bytes>>) -> Response<Body> {
    answer.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

/// Static files and the deployment mode need no credential or project.
pub(super) fn public(path: &str, mode: Value) -> HttpReply {
    if let Some((mime, bytes)) = assets::asset(path) {
        let mut response = reply(200, mime, Bytes::from_static(bytes))?;
        if path == assets_ext::VIEW_FRAME {
            response.headers_mut().insert("content-security-policy", assets_ext::VIEW_POLICY);
        }
        return Ok(response);
    }
    match path {
        "/mode.json" => reply(200, "application/json", mode.to_string().into()),
        _ => reply(404, "text/plain", Bytes::new()),
    }
}
