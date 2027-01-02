//! Request bodies: the JSON of an operation, and after that the rows of an edit or the bytes of a file.
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::HeaderMap;
use hyper::body::{Body, Incoming};
use tl_api::{Access, MAX_UPLOAD, Operation, Permission};
use tl_core::{Error, Result, invalid, runtime};
use tokio::time::{sleep, timeout};

pub(crate) const MAX_JSON: usize = 16 << 20;
/// How long a sender may stay silent within a request.
const SILENCE: Duration = Duration::from_secs(60);
/// The slowest sender may take a minute and this much for each second after that.
const SLOWEST: usize = 128 << 10;
/// What is read of a request that is refused already, so that its sender gets to read why. Strangers get less.
const REFUSED: (usize, Duration) = (64 << 10, Duration::from_millis(100));
/// How long a refused sender with more to say keeps its connection. Closing one with unread bytes also throws away
/// the answer, which needs up to a few round trips.
const LINGER: Duration = Duration::from_secs(1);
const TOO_LARGE: (usize, Duration) = (MAX_UPLOAD, Duration::from_secs(10));

/// The next part of a body.
async fn next(body: &mut Incoming) -> Result<Option<Bytes>> {
    loop {
        let frame =
            timeout(SILENCE, body.frame()).await.map_err(|_| runtime("the request stopped coming"))?;
        let Some(frame) = frame else { return Ok(None) };
        let frame = frame.map_err(|_| runtime("the request was cut short"))?;
        // Trailers say nothing here.
        if let Ok(data) = frame.into_data() {
            return Ok(Some(data));
        }
    }
}

/// A whole body of up to `limit` bytes. Its sender has to be known.
pub(crate) async fn read(body: Incoming, limit: usize) -> Result<Bytes> {
    read_metered(body, limit, |_| Ok(())).await
}

/// The same for a sender who may only send so much. `meter` refuses bytes before anybody keeps them.
async fn read_metered(
    mut body: Incoming,
    limit: usize,
    mut meter: impl FnMut(u64) -> Result<()>,
) -> Result<Bytes> {
    // A size that is known counts at once, so that nothing is read of what does not fit.
    let known = body.size_hint().exact();
    if let Some(size) = known.filter(|size| *size <= limit as u64)
        && let Err(error) = meter(size)
    {
        drain(body).await;
        return Err(error);
    }
    let mut all = BytesMut::new();
    let whole = async {
        while let Some(part) = next(&mut body).await? {
            if all.len() + part.len() > limit {
                return Ok(false);
            }
            if known.is_none() {
                meter(part.len() as u64)?;
            }
            all.extend_from_slice(&part);
        }
        Ok::<_, Error>(true)
    };
    let longest = SILENCE + Duration::from_secs((limit / SLOWEST) as u64);
    let whole = timeout(longest, whole).await.map_err(|_| runtime("the request took too long"))?;
    let whole = match whole {
        Ok(whole) => whole,
        Err(error) => {
            drain(body).await;
            return Err(error);
        }
    };
    if !whole {
        forget(body, TOO_LARGE).await;
        let limit =
            if limit < 1 << 20 { format!("{} KiB", limit >> 10) } else { format!("{} MiB", limit >> 20) };
        return Err(invalid(format!("a request may have up to {limit}")));
    }
    Ok(all.freeze())
}

/// Read a little of what a refused sender still says.
pub(crate) async fn drain(body: Incoming) {
    forget(body, REFUSED).await;
}

async fn forget(mut body: Incoming, (mut left, limit): (usize, Duration)) {
    let rest = async {
        while let Ok(Some(part)) = next(&mut body).await {
            left = left.saturating_sub(part.len());
            if left == 0 {
                break;
            }
        }
    };
    let ended = timeout(limit, rest).await.is_ok() && body.is_end_stream();
    if !ended {
        // Nothing of the rest is read, so the sender has to wait, and finds the answer.
        tokio::spawn(async move {
            sleep(LINGER).await;
            drop(body);
        });
    }
}

/// Why the JSON of an operation is wrong. The decoder quotes what it read, which could be a secret.
fn malformed(name: &str, error: &str) -> Error {
    match name {
        "Secrets" | "Tokens" | "App" => invalid(format!("{name}: this is not a valid request")),
        _ => invalid(format!("{name}: {error}")),
    }
}

/// The operation of a route with the whole request, and the rows or bytes that are its last part. `access` admits an
/// upload, and `meter` its size.
pub(super) async fn operation(
    name: &str,
    body: Incoming,
    access: &Access,
    meter: impl FnMut(u64) -> Result<()>,
) -> Result<(Operation, Bytes, Bytes)> {
    let missing = || Error::NotFound(format!("no such operation: {name}"));
    if !name.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        drain(body).await;
        return Err(missing());
    }
    let needed: &[Permission] = match name {
        "Edit" | "BlobPut" => &[Permission::Edit],
        // Code is sent to run it.
        "StageSource" => &[Permission::Code, Permission::Run],
        _ => &[],
    };
    let upload = !needed.is_empty();
    // Which table it names stands in the request. Nobody without the right to any gets to send that much.
    if let Some(right) = needed.iter().find(|permission| !access.allow.contains_key(permission)) {
        drain(body).await;
        return Err(Error::PermissionDenied(format!("this token does not allow {}", right.name())));
    }
    let whole =
        if upload { read_metered(body, MAX_UPLOAD, meter).await? } else { read(body, MAX_JSON).await? };
    let (mut json, mut rows) = (whole.clone(), Bytes::new());
    if upload && let Some(end) = json.iter().position(|byte| *byte == b'\n') {
        rows = json.split_off(end + 1);
    }
    let text = std::str::from_utf8(&json).map_err(|_| invalid("expected UTF-8 JSON"))?.trim();
    let tagged = if text.is_empty() { format!("\"{name}\"") } else { format!("{{\"{name}\":{text}}}") };
    let operation = serde_json::from_str(&tagged).map_err(|error| {
        let error = error.to_string();
        if error.starts_with(&format!("unknown variant `{name}`")) {
            missing()
        } else {
            malformed(name, &error)
        }
    })?;
    Ok((operation, whole, rows))
}

/// The key of a change that its sender may send again.
pub(super) fn repeats(headers: &HeaderMap) -> Result<Option<&str>> {
    let Some(key) = headers.get("idempotency-key") else { return Ok(None) };
    let key = key.to_str().ok().filter(|key| (16..=128).contains(&key.len()));
    key.map(Some).ok_or_else(|| invalid("an idempotency key has 16 to 128 visible characters"))
}
