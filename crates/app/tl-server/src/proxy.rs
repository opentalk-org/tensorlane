//! `/v1/<project>/objects/<key>`: objects for workers that have no storage credentials, and for other stores that
//! fetch a branch. Each request is checked against the live token, so that revoking it ends all access.
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use http_body_util::BodyDataStream;
use hyper::body::{Body as _, Incoming};
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use tl_api::Permission;
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::is_upstream;
use tokio::time::{Instant, sleep_until};

use crate::auth::{Ask, Refusal, bearer};
use crate::http::{Body, decode, drain, plain, streamed};
use crate::listen::Way;
use crate::neighbours::Slot;
use crate::registry::{Credential, ObjectScope};
use crate::server::Server;
use crate::source::ObjectProxy;

const MAX_KEY: usize = 1024;

/// A key that means the same to every store and file system. One with `..` could leave its prefix.
pub(crate) fn check_key(key: &str) -> Result<()> {
    let part = |part: &str| {
        !part.is_empty()
            && !part.starts_with('.')
            && !part.contains(['\\', '%'])
            && !part.contains(char::is_control)
    };
    if key.len() > MAX_KEY || !key.trim_end_matches('/').split('/').all(part) || key.ends_with("//") {
        return Err(Error::PermissionDenied("this is not the key of an object".into()));
    }
    Ok(())
}

fn covers(scope: &ObjectScope, key: &str) -> bool {
    let prefix = scope.prefix.trim_end_matches('/');
    key.strip_prefix(prefix).is_some_and(|rest| rest.starts_with('/') && rest.len() > 1)
}

/// What a request may do with objects.
#[derive(Clone, PartialEq, Eq)]
enum Reach {
    /// A worker, below its prefix.
    Scope(ObjectScope),
    /// A user of all data, who reads the versions of the store and nothing else of it.
    Upstream,
}

impl Reach {
    fn of(credential: &Credential) -> Result<Self> {
        match &credential.objects {
            Some(scope) => Ok(Self::Scope(scope.clone())),
            None => Ask::Whole(&[Permission::Read, Permission::Storage])
                .check(&credential.access)
                .map(|()| Self::Upstream),
        }
    }

    fn covers(&self, key: &str) -> bool {
        match self {
            Self::Scope(scope) => covers(scope, key),
            Self::Upstream => is_upstream(key),
        }
    }

    fn writes(&self) -> bool {
        matches!(self, Self::Scope(scope) if scope.write)
    }
}

/// `bytes=start-end`, the only form that workers use.
fn range(headers: &HeaderMap) -> Result<Option<Range<u64>>> {
    let Some(range) = headers.get("range") else { return Ok(None) };
    let parse = || {
        let (start, end) = range.to_str().ok()?.strip_prefix("bytes=")?.split_once('-')?;
        let (start, end): (u64, u64) = (start.parse().ok()?, end.parse().ok()?);
        (start <= end).then(|| end.checked_add(1).map(|end| start..end)).flatten()
    };
    parse().map(Some).ok_or_else(|| invalid("expected a range such as bytes=0-99"))
}

type Parts = BoxStream<'static, Result<Bytes>>;

/// Limits of one transfer.
#[derive(Clone, Copy)]
struct Limits {
    bytes: u64,
    /// How long nothing may come.
    silence: Duration,
    /// How often the token is checked again.
    recheck: Duration,
}

const LIMITS: Limits = Limits {
    // The most that S3 takes in one request.
    bytes: 5 << 30,
    silence: Duration::from_secs(60),
    recheck: Duration::from_secs(1),
};

/// The parts of a transfer as long as there are no more than allowed, they keep coming, and `admitted` agrees.
fn guarded<F, A>(parts: Parts, limits: Limits, admitted: A) -> Parts
where
    F: Future<Output = Result<()>> + Send + 'static,
    A: Fn() -> F + Send + 'static,
{
    let first = (parts, admitted, 0_u64, Instant::now());
    let next = move |(mut parts, admitted, sent, mut checked): (Parts, A, u64, Instant)| async move {
        let deadline = Instant::now() + limits.silence;
        let part = loop {
            // Also while nothing comes, so that a revoked token holds no connection.
            tokio::select! {
                part = parts.next() => break part,
                () = sleep_until(deadline) => return Err(runtime("the transfer stopped coming")),
                () = sleep_until(checked + limits.recheck) => {
                    admitted().await?;
                    checked = Instant::now();
                }
            }
        };
        let Some(part) = part.transpose()? else { return Ok(None) };
        let sent = sent.saturating_add(part.len() as u64);
        if sent > limits.bytes {
            return Err(too_large(limits.bytes));
        }
        Ok(Some((part, (parts, admitted, sent, checked))))
    };
    stream::try_unfold(first, next).boxed()
}

fn too_large(limit: u64) -> Error {
    invalid(format!("an object may have up to {limit} bytes"))
}

fn denied(message: &str) -> Error {
    Error::PermissionDenied(message.into())
}

pub(crate) async fn serve(
    server: &Arc<Server>,
    project: &str,
    raw: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    match transfer(server, project, raw, &request).await {
        Ok((objects, key, admitted)) => {
            let _life = match server.enter(project) {
                Ok(life) => life,
                Err(error) => {
                    drain(request.into_body()).await;
                    return Err(error.into());
                }
            };
            let counts = server.counts.get(project).filter(|_| request.method() == Method::PUT);
            let _upload = counts.map(|counts| counts.upload());
            exchange(&*objects, &key, admitted, request).await
        }
        Err(refusal) => {
            drain(request.into_body()).await;
            Err(refusal)
        }
    }
}

type Admitted = Box<dyn Fn() -> BoxFuture<'static, Result<()>> + Send>;

/// Check a request, and return what checks its token again later.
async fn transfer(
    server: &Arc<Server>,
    project: &str,
    raw: &str,
    request: &Request<Incoming>,
) -> std::result::Result<(Arc<dyn ObjectProxy>, String, Admitted), Refusal> {
    let credential = server.identify(request.headers(), Way::of(request)).await?.ok_or(Refusal::Unknown)?;
    let project = server.projects.get(project).filter(|slot| credential.covers(slot.store().as_ref()));
    let project = project.ok_or(Refusal::Unknown)?;
    server.admit(&credential)?;
    let reach = Reach::of(&credential)?;
    let key = decode(raw).ok_or_else(|| denied("this is not the key of an object"))?;
    check_key(&key)?;
    if key.ends_with('/') || !reach.covers(&key) {
        return Err(denied("this token does not reach this object").into());
    }
    match *request.method() {
        Method::GET => {}
        Method::PUT if reach.writes() => {}
        Method::PUT => return Err(denied("this token only reads objects").into()),
        _ => return Err(invalid("expected GET or PUT").into()),
    }
    let missing = || Error::NotFound("this project has no object proxy".into());
    let objects = match project {
        Slot::Open(project) => project.objects.clone(),
        Slot::Listed(_) => None,
    };
    let objects = objects.ok_or_else(missing)?;
    let secret = bearer(request.headers()).map(str::to_owned);
    let server = server.clone();
    let admitted = move || {
        let (server, secret, reach) = (server.clone(), secret.clone(), reach.clone());
        let check = async move {
            // Visitors have no token that anybody could revoke.
            let Some(secret) = secret else { return Ok(()) };
            match server.registry.admit(&secret).await? {
                Some(now) if Reach::of(&now).is_ok_and(|now| now == reach) => Ok(()),
                _ => Err(denied("this token was revoked")),
            }
        };
        check.boxed()
    };
    Ok((objects, key, Box::new(admitted)))
}

async fn exchange(
    objects: &dyn ObjectProxy,
    key: &str,
    admitted: Admitted,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    if request.method() == Method::PUT {
        let size = request.body().size_hint().exact();
        if size.is_some_and(|size| size > LIMITS.bytes) {
            drain(request.into_body()).await;
            return Err(too_large(LIMITS.bytes).into());
        }
        let body = BodyDataStream::new(request.into_body());
        let body = body.map_err(|_| runtime("the upload was cut short")).boxed();
        objects.put(key, size, guarded(body, LIMITS, admitted)).await?;
        return Ok(plain(204, "text/plain", ""));
    }
    let range = range(request.headers())?;
    let part = range.clone();
    let missing = || Error::NotFound("no such object".into());
    let found = objects.get(key, range.clone()).await?.ok_or_else(missing)?;
    let size = found.size;
    let mut response = plain(200, "application/octet-stream", "");
    if let Some(Range { start, end }) = range {
        let part = if start < found.size {
            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
            format!("bytes {start}-{}/{}", end.min(found.size) - 1, found.size)
        } else {
            *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            format!("bytes */{}", found.size)
        };
        response.headers_mut().insert("content-range", part.parse().map_err(runtime)?);
        if start >= found.size {
            return Ok(response);
        }
    }
    let limits = Limits { bytes: u64::MAX, ..LIMITS };
    let data = guarded(found.data, limits, admitted);
    *response.body_mut() = streamed("application/octet-stream", data).into_body();
    // The reader then notices an answer that ends too early or goes on too long.
    let len = part.map_or(size, |part| part.end.min(size) - part.start);
    response.headers_mut().insert("content-length", len.into());
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_covers_whole_segments() {
        let scope = ObjectScope { prefix: "tenants/a".into(), write: false };
        assert!(covers(&scope, "tenants/a/x"));
        for outside in ["tenants/a", "tenants/a/", "tenants/ab", "tenants/ab/x", "tenants", "x/tenants/a/x"] {
            assert!(!covers(&scope, outside), "{outside}");
        }
        assert!(covers(&ObjectScope { prefix: "tenants/a/".into(), write: false }, "tenants/a/x"));
    }

    #[test]
    fn keys_have_one_meaning() {
        for good in ["a", "a/b.c", "a/b/"] {
            assert!(check_key(good).is_ok(), "{good}");
        }
        for bad in
            ["", "/", "/a", "a//b", "a//", "a/../b", "..", "a/./b", "a/.b", "a\\b", "a\0", "a/%2e%2e/b"]
        {
            assert!(check_key(bad).is_err(), "{bad:?}");
        }
    }

    const MOMENT: Duration = Duration::from_millis(20);

    fn limits(bytes: u64) -> Limits {
        Limits { bytes, silence: MOMENT * 5, recheck: MOMENT }
    }

    async fn passed(parts: Parts, limits: Limits) -> Result<usize> {
        let all = guarded(parts, limits, || async { Ok(()) });
        all.try_fold(0, |sum, part| async move { Ok(sum + part.len()) }).await
    }

    #[tokio::test]
    async fn a_transfer_ends_when_it_is_too_large_or_silent() {
        let parts = || stream::iter([Ok(Bytes::from_static(b"abc")), Ok(Bytes::from_static(b"de"))]);
        assert_eq!(passed(parts().boxed(), limits(5)).await, Ok(5));
        assert_eq!(passed(parts().boxed(), limits(4)).await, Err(too_large(4)));
        let silent = parts().chain(stream::pending()).boxed();
        let error = passed(silent, limits(9)).await.unwrap_err();
        assert!(error.to_string().contains("stopped coming"), "{error}");
    }

    #[tokio::test]
    async fn a_transfer_ends_when_its_token_is_revoked() {
        let limits = Limits { silence: Duration::from_secs(60), ..limits(9) };
        let parts = stream::iter([Ok(Bytes::from_static(b"abc"))]).chain(stream::pending()).boxed();
        let mut all = guarded(parts, limits, || async { Err(denied("this token was revoked")) });
        assert!(all.next().await.unwrap().is_ok());
        assert_eq!(all.next().await, Some(Err(denied("this token was revoked"))));
        assert!(all.next().await.is_none());
    }
}
