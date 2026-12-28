//! Pass a scanned project's API requests to the process that owns its store.
use super::super::http::Body;
use crate::local::attached::Attached;
use http_body_util::BodyExt;
use hyper::{Request, Response, body::Incoming, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::sync::Arc;
use tl_core::runtime;
use tokio::net::TcpStream;

/// Whether the owner could have received the request.
pub(super) enum Failure {
    /// Nothing reached the owner, so any route can go to the next owner.
    Unsent,
    /// The owner may have acted, so the request is never replayed.
    Sent(tl_core::Error),
}

type Unsent = Option<Box<Request<Incoming>>>;

/// Pass one API request to the owner, which knows the project by its folder,
/// and its answer back as it comes. The owner's window lets the same
/// visitors in and checks tokens itself, so nothing is read on the way.
pub(super) async fn relay(
    owner: &Arc<Attached>,
    folder: &str,
    mut request: Request<Incoming>,
) -> std::result::Result<Response<Body>, (Failure, Unsent)> {
    let Ok(stream) = TcpStream::connect(&owner.host).await else {
        return Err((Failure::Unsent, Some(Box::new(request))));
    };
    let lost = |error| (Failure::Sent(runtime(error)), None);
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.map_err(lost)?;
    tokio::spawn(connection);
    // A file link has two parts after the project.
    let operation = super::super::http::route(request.uri().path()).map_or("", |(_, name)| name);
    let mut path = String::from("/v1/");
    for byte in folder.bytes() {
        path.push_str(&format!("%{byte:02X}"));
    }
    path = format!("{path}/{operation}");
    *request.uri_mut() = path.parse().map_err(|error| (Failure::Sent(runtime(error)), None))?;
    // The page's own site was compared with the name it used here.
    let same = super::super::http::foreign(request.headers()).is_none();
    let host = owner.host.parse().map_err(|error| (Failure::Sent(runtime(error)), None))?;
    request.headers_mut().insert("host", host);
    if same {
        request.headers_mut().remove("origin");
    }
    let answer = sender.send_request(request).await.map_err(lost)?;
    // The grant stays until the answer ends.
    let owner = owner.clone();
    Ok(answer.map(|body| {
        body.map_err(move |error| {
            let _held = &owner;
            std::io::Error::other(error)
        })
        .boxed_unsync()
    }))
}
