//! `/v1/<project>/objects/<key>`: objects for workers that have no storage credentials, and for other stores that
//! fetch a branch. Each request is checked against the live token, so that revoking it ends all access.
mod guard;
mod headers;
mod reach;

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use http_body_util::BodyDataStream;
use hyper::body::{Body as _, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::ProjectStore;
use tokio::time::Instant;

use self::guard::{Admitted, LIMITS, Limits, guarded, too_large};
use self::headers::{condition, if_match, range, tag};
pub(crate) use self::reach::check_key;
use self::reach::{Reach, Rule};
use crate::auth::{Refusal, bearer};
use crate::http::{Body, decode, drain, plain, streamed};
use crate::listen::Way;
use crate::neighbours::Slot;
use crate::server::Server;
use crate::source::ObjectProxy;

/// Most keys in one answer.
const PAGE: usize = 1000;
/// Most bytes of a ref, which is all in memory while it is written.
const REF: u64 = 1 << 20;

fn changed() -> Response<Body> {
    plain(412, "text/plain", "")
}

fn denied(message: &str) -> Error {
    Error::PermissionDenied(message.into())
}

/// `?prefix=...&after=...&limit=...`
#[derive(Debug, PartialEq, Eq)]
struct Query {
    prefix: String,
    after: Option<String>,
    limit: usize,
}

impl Query {
    fn parse(text: &str) -> Result<Self> {
        let mut query = Self { prefix: String::new(), after: None, limit: PAGE };
        for pair in text.split('&').filter(|pair| !pair.is_empty()) {
            let (name, raw) = pair.split_once('=').unwrap_or((pair, ""));
            let wrong = || invalid(format!("invalid {name} of a list"));
            let value = if raw.is_empty() { String::new() } else { decode(raw).ok_or_else(wrong)? };
            match name {
                "prefix" => query.prefix = value,
                "after" => query.after = Some(value).filter(|after| !after.is_empty()),
                "limit" => query.limit = value.parse::<usize>().map_err(|_| wrong())?.min(PAGE),
                _ => return Err(invalid("expected prefix, after and limit")),
            }
        }
        if !query.prefix.is_empty() {
            check_key(&query.prefix)?;
        }
        Ok(query)
    }
}

/// What a request does with an object.
enum Action {
    Read,
    Delete,
    Put,
    /// Add an object that never changes.
    Create,
    /// Replace the version that the sender knows, or add the object if that is none.
    Swap(Option<String>, Rule),
}

impl Action {
    fn of(request: &Request<Incoming>, reach: &Reach, key: &str) -> Result<Self> {
        let reads_only = || denied("this token does not write this object");
        match *request.method() {
            Method::GET | Method::HEAD => Ok(Self::Read),
            Method::DELETE if reach.deletes(key) => Ok(Self::Delete),
            Method::DELETE => Err(denied("this token does not delete this object")),
            Method::PUT => {
                let rule = reach.writes(key).ok_or_else(reads_only)?;
                match (rule, condition(request.headers())?) {
                    (Rule::Any, None) => Ok(Self::Put),
                    (Rule::Once, None | Some(None)) | (Rule::Any, Some(None)) => Ok(Self::Create),
                    (Rule::Once, Some(Some(_))) => Err(denied("this object never changes")),
                    (Rule::Ref, None) => Err(denied("a ref needs If-Match or If-None-Match")),
                    (rule, Some(expected)) => Ok(Self::Swap(expected, rule)),
                }
            }
            _ => Err(invalid("expected GET, HEAD, PUT or DELETE")),
        }
    }

    fn most(&self) -> u64 {
        if matches!(self, Self::Swap(_, Rule::Ref)) { REF } else { LIMITS.bytes }
    }
}

pub(crate) async fn serve(
    server: &Arc<Server>,
    project: &str,
    raw: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let allows = |reach: &Reach| {
        let key = decode(raw).ok_or_else(|| denied("this is not the key of an object"))?;
        check_key(&key)?;
        if key.ends_with('/') || !reach.reads(&key) {
            return Err(denied("this token does not reach this object"));
        }
        let action = Action::of(&request, reach, &key)?;
        if request.body().size_hint().exact().is_some_and(|size| size > action.most()) {
            return Err(too_large(action.most()));
        }
        Ok((key, action))
    };
    let entered = enter(server, project, &request, allows).await;
    let entered = entered.and_then(|entered| Ok((entered, server.enter(project)?)));
    let ((Entered { objects, admitted, .. }, (key, action)), _life) = match entered {
        Ok(entered) => entered,
        Err(refusal) => {
            drain(request.into_body()).await;
            return Err(refusal);
        }
    };
    match action {
        Action::Read => read(&*objects, &key, admitted, request).await,
        Action::Delete => delete(&*objects, &key, admitted, request).await,
        write => {
            let _upload = server.counts.get(project).map(|counts| counts.upload());
            store(&*objects, &key, write, admitted, request).await
        }
    }
}

/// Who asks for objects of a project, and what they may do with them.
struct Entered {
    objects: Arc<dyn ObjectProxy>,
    reach: Reach,
    admitted: Admitted,
}

/// Check the sender of a request. `allows` says what it asks for, or why they may not do that.
async fn enter<T>(
    server: &Arc<Server>,
    project: &str,
    request: &Request<Incoming>,
    allows: impl FnOnce(&Reach) -> Result<T>,
) -> std::result::Result<(Entered, T), Refusal> {
    let (way, checked) = (Way::of(request), Instant::now());
    let credential = server.identify(request.headers(), way).await?.ok_or(Refusal::Unknown)?;
    let project = server.projects.get(project).filter(|slot| credential.covers(slot.store().as_ref()));
    let project = project.ok_or(Refusal::Unknown)?;
    server.admit(&credential)?;
    let reach = Reach::of(server, &credential, way)?;
    let asked = allows(&reach)?;
    let missing = || Error::NotFound("this project has no object proxy".into());
    let objects = match project {
        Slot::Open(project) => project.objects.clone(),
        Slot::Listed(_) => None,
    };
    let objects = objects.ok_or_else(missing)?;
    let secret = bearer(request.headers()).map(str::to_owned);
    let (server, known) = (server.clone(), reach.clone());
    let check = move || {
        let (server, secret, reach) = (server.clone(), secret.clone(), known.clone());
        let check = async move {
            // Visitors have no token that anybody could revoke.
            let Some(secret) = secret else { return Ok(()) };
            match server.registry.admit(&secret).await? {
                Some(now) if Reach::of(&server, &now, way).is_ok_and(|now| now == reach) => Ok(()),
                _ => Err(denied("this token was revoked")),
            }
        };
        check.boxed()
    };
    Ok((Entered { objects, reach, admitted: Admitted::new(checked, Arc::new(check)) }, asked))
}

/// The objects below a prefix that the token reaches, as JSON. A list of nothing tells the clock of the store.
pub(crate) async fn list(
    server: &Arc<Server>,
    project: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let answer = listed(server, project, &request).await;
    drain(request.into_body()).await;
    answer
}

async fn listed(
    server: &Arc<Server>,
    project: &str,
    request: &Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let allows = |reach: &Reach| {
        if request.method() != Method::GET {
            return Err(invalid("expected GET"));
        }
        let query = Query::parse(request.uri().query().unwrap_or_default())?;
        if reach.lists(&query.prefix) {
            Ok(query)
        } else {
            Err(denied("this token does not list these objects"))
        }
    };
    let (Entered { objects, reach, mut admitted }, query) = enter(server, project, request, allows).await?;
    let _life = server.enter(project)?;
    let shown = |key: &str| reach.reads(key);
    let found = async {
        if query.limit == 0 {
            return Ok((Vec::new(), Some(objects.time_ms().await?)));
        }
        let found = objects.list(&query.prefix, query.after.as_deref(), query.limit, &shown).await?;
        Ok::<_, Error>((found, None))
    }
    .await;
    admitted.still().await?;
    let (found, time) = found?;
    let mut response = plain(200, "application/json", serde_json::to_vec(&found).map_err(runtime)?);
    if let Some(time) = time {
        response.headers_mut().insert("tl-store-time", time.into());
    }
    Ok(response)
}

async fn delete(
    objects: &dyn ObjectProxy,
    key: &str,
    mut admitted: Admitted,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    drain(request.into_body()).await;
    admitted.still().await?;
    admitted.during(objects.delete(key)).await?;
    Ok(plain(204, "text/plain", ""))
}

async fn store(
    objects: &dyn ObjectProxy,
    key: &str,
    action: Action,
    admitted: Admitted,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let (size, limits) = (request.body().size_hint().exact(), Limits { bytes: action.most(), ..LIMITS });
    let body = BodyDataStream::new(request.into_body());
    let body = body.map_err(|_| runtime("the upload was cut short")).boxed();
    // The store shows an object only after the end of this, which the token has to live to see.
    let body = guarded(body, limits, admitted.clone());
    // And it may take its time after that.
    let version = match action {
        Action::Create => admitted.during(objects.create(key, size, body)).await?,
        Action::Swap(expected, Rule::Ref) => {
            let parts: Vec<Bytes> = body.try_collect().await?;
            let content = Bytes::from(parts.concat());
            if !ProjectStore::peers_keep(key, &content) {
                return Err(denied("this token does not remove a branch").into());
            }
            let content = stream::iter([Ok(content)]).boxed();
            admitted.during(objects.swap(key, expected.as_deref(), content)).await?
        }
        Action::Swap(expected, _) => admitted.during(objects.swap(key, expected.as_deref(), body)).await?,
        Action::Put | Action::Read | Action::Delete => {
            admitted.during(objects.put(key, size, body)).await?;
            return Ok(plain(204, "text/plain", ""));
        }
    };
    let Some(version) = version else { return Ok(changed()) };
    let mut response = plain(204, "text/plain", "");
    tag(&mut response, Some(&version))?;
    Ok(response)
}

async fn read(
    objects: &dyn ObjectProxy,
    key: &str,
    mut admitted: Admitted,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let expected = if_match(request.headers())?;
    let head = request.method() == Method::HEAD;
    // Only its size and version count, and nothing is read for an empty part.
    let range = if head { Some(0..0) } else { range(request.headers())? };
    let missing = || Error::NotFound("no such object".into());
    let found = objects.get(key, range.clone()).await;
    admitted.still().await?;
    let found = found?.ok_or_else(missing)?;
    if expected.is_some() && expected != found.version {
        return Ok(changed());
    }
    let size = found.size;
    let mut response = plain(200, "application/octet-stream", "");
    tag(&mut response, found.version.as_deref())?;
    if head {
        response.headers_mut().insert("content-length", size.into());
        return Ok(response);
    }
    let part = range.clone();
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
    fn a_query_names_keys_only() {
        let query = Query::parse("prefix=jobs%2F7%2F&after=jobs/7/a%26b&limit=5000").unwrap();
        let after = Some("jobs/7/a&b".to_owned());
        assert_eq!(query, Query { prefix: "jobs/7/".into(), after, limit: PAGE });
        assert_eq!(
            Query::parse("prefix=").unwrap(),
            Query { prefix: String::new(), after: None, limit: PAGE }
        );
        for bad in ["prefix=../x", "prefix=jobs%2F..%2Fx", "prefix=%zz", "limit=x", "other=1", "prefix=/"] {
            assert!(Query::parse(bad).is_err(), "{bad}");
        }
    }
}
