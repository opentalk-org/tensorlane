//! Plain HTTP for both forms of `tl ui`. Hosted requests use the server's own listener.
use super::{
    super::http::{self, Body},
    Reach, reply,
    screen::{self, Screen},
    streamed,
};
use futures::{TryStreamExt, stream};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    header::HeaderValue,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{net::SocketAddr, sync::Mutex, time::Duration};
use tl_api::Visitors;
use tl_core::{Result, Set, runtime};
use tokio::{net::TcpListener, sync::Semaphore, time::Instant};

/// Requests that reach a project at once. Tabs waiting in a screen poll hold
/// a connection only, so they never take a place from a page that loads.
const REQUESTS: usize = 16;
const CONNECTIONS: usize = 256;
const LIMIT: Duration = Duration::from_secs(60);

/// Local Workbench clients inherit the launcher's access. The network or
/// reverse proxy is responsible for restricting who can reach this port.
pub(super) async fn bind(addr: SocketAddr) -> Result<(TcpListener, String)> {
    let listener = TcpListener::bind(addr).await.map_err(runtime)?;
    let address = listener.local_addr().map_err(runtime)?;
    Ok((listener, format!("http://{address}/")))
}

/// Whether pages may reach this machine under the name they used. A website
/// can point its own name here, and its pages would then count as ours.
fn known_host(headers: &hyper::HeaderMap, named: &Set<String>) -> bool {
    let Some(host) = headers.get("host").and_then(|host| host.to_str().ok()) else { return false };
    let port = |port: &str| port.bytes().all(|b| b.is_ascii_digit());
    let name = host.rsplit_once(':').filter(|(_, end)| port(end)).map_or(host, |(name, _)| name);
    let address = name.trim_start_matches('[').trim_end_matches(']');
    let own = rustix::system::uname();
    let own = own.nodename().to_str().unwrap_or_default();
    address.parse::<std::net::IpAddr>().is_ok()
        || name.eq_ignore_ascii_case("localhost")
        || !own.is_empty() && name.eq_ignore_ascii_case(own)
        || named.iter().any(|named| name.eq_ignore_ascii_case(named))
}

const UNKNOWN_HOST: &str =
    "This name is not known here. Open the address by its IP, or start tl ui with --allow-host and the name.";

/// Let the Workbench's own page frame its apps, and probe that the browser
/// reaches them: other ports of the address the browser used.
fn admit_apps(mut answer: Response<Body>, host: Option<String>) -> Response<Body> {
    if let Some(host) = host
        && answer.headers().get("content-type").is_some_and(|kind| kind == "text/html")
        && let Some(policy) = answer.headers_mut().get_mut("content-security-policy")
        && let Ok(text) = policy.to_str()
        && text.contains("frame-ancestors 'none'")
        && let Ok(wider) =
            format!("{text}; frame-src 'self' http://{host}:*; connect-src 'self' http://{host}:*").parse()
    {
        *policy = wider;
    }
    answer
}

/// The connection ends with this answer.
fn closing(mut answer: Response<Body>) -> Response<Body> {
    answer.headers_mut().insert("connection", HeaderValue::from_static("close"));
    answer
}

/// The name in a Host header; None for an IPv6 address, which a policy cannot name.
fn host_name(headers: &hyper::HeaderMap) -> Option<String> {
    let host = headers.get("host")?.to_str().ok()?;
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    let plain =
        !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'));
    plain.then(|| name.to_owned())
}

/// Serve bounded, short-lived browser connections until the listener fails.
/// `/screen/` is this window's own (see `screen.rs`); `handle` answers the rest.
///
/// Pages use one connection a request, so an idle tab holds no place. A
/// client of the API keeps its connection, and its streams have no limit.
///
/// `controls` says whose tabs a request may see and move.
pub(super) async fn accept<H, F>(
    listener: TcpListener,
    visitors: &Visitors,
    controls: impl Fn(&hyper::HeaderMap) -> Reach + Copy,
    handle: H,
) -> Result<()>
where
    H: Fn(Request<Incoming>) -> F + Copy,
    F: Future<Output = std::result::Result<Response<Body>, hyper::http::Error>>,
{
    let (screen, places) = (&Screen::default(), &Semaphore::new(REQUESTS));
    stream::try_unfold(listener, |l| async move {
        let (socket, _) = l.accept().await?;
        Ok::<_, std::io::Error>(Some((socket, l)))
    })
    .try_for_each_concurrent(CONNECTIONS, |socket| async move {
        // The limit covers the connection's own work, not its wait for a place.
        let ends = &Mutex::new(Some(Instant::now() + LIMIT));
        let set = |at| *ends.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = at;
        let place = &Mutex::new(None);
        let service = service_fn(|request: Request<Incoming>| async move {
            if !known_host(request.headers(), &visitors.hosts) {
                return reply(403, "text/plain", Bytes::from_static(UNKNOWN_HOST.as_bytes())).map(streamed);
            }
            if http::route(request.uri().path()).is_some() {
                set(None);
                return handle(request).await;
            }
            if http::foreign(request.headers()).is_some() {
                return reply(403, "text/plain", Bytes::from_static(b"Workbench access denied"))
                    .map(streamed);
            }
            if let Some(route) = request.uri().path().strip_prefix(screen::PREFIX) {
                let reach = match screen::controls(request.method(), route) {
                    true => controls(request.headers()),
                    false => Reach::All,
                };
                if matches!(&reach, Reach::Only(none) if none.is_empty()) {
                    return reply(403, "text/plain", Bytes::from_static(b"this needs the permission screen"))
                        .map(streamed);
                }
                return screen.serve(request, &reach).await.map(streamed).map(closing);
            }
            set(None);
            let taken = places.acquire().await;
            set(Some(Instant::now() + LIMIT));
            // Held until the connection ends: the reply still has to be sent.
            *place.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = taken.ok();
            let host = host_name(request.headers());
            Ok(closing(admit_apps(handle(request).await?, host)))
        });
        let connection = http1::Builder::new()
            .timer(TokioTimer::new())
            .header_read_timeout(LIMIT)
            .serve_connection(TokioIo::new(socket), service);
        let mut connection = std::pin::pin!(connection);
        loop {
            let end = *ends.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let until = end.unwrap_or_else(|| Instant::now() + LIMIT);
            tokio::select! {
                _ = &mut connection => break,
                () = tokio::time::sleep_until(until) => {
                    // Still waiting for a place, or the limit moved meanwhile.
                    let end = *ends.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    if end.is_some_and(|end| end <= Instant::now()) {
                        break;
                    }
                }
            }
        }
        Ok(())
    })
    .await
    .map_err(runtime)
}

#[test]
fn a_website_that_points_its_name_here_is_refused() {
    let known = |host: &str, named: &[&str]| {
        let headers = [(hyper::header::HOST, host.parse().unwrap())].into_iter().collect();
        known_host(&headers, &named.iter().map(|name| (*name).to_owned()).collect())
    };
    for host in ["127.0.0.1:7749", "100.64.0.7", "[::1]:7749", "localhost:7749", "LOCALHOST"] {
        assert!(known(host, &[]), "{host}");
    }
    let own = rustix::system::uname().nodename().to_str().unwrap().to_owned();
    assert!(known(&format!("{own}:7749"), &[]));
    for host in ["evil.example:7749", "127.0.0.1.evil.example", "localhost.evil.example", ""] {
        assert!(!known(host, &[]), "{host}");
    }
    assert!(known("ui.internal", &["ui.internal"]) && !known("a.ui.internal", &["ui.internal"]));
}
