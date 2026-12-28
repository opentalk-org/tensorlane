//! One request body: the operation's JSON, then for an upload its bytes.
use futures::{Stream, StreamExt};
use http_body_util::BodyDataStream;
use hyper::body::{Bytes, Incoming};
use std::{
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};
use tl_api::Operation;
use tl_core::{Error, Result, invalid, runtime};

/// The JSON of one operation. Rows and files follow it and have no such limit.
const REQUEST_BYTES: usize = 16 << 20;

/// What is read of an upload that was refused, and for how long.
const REFUSED: (usize, Duration) = (1 << 30, Duration::from_secs(60));

/// The bytes of a request. An upload that is refused is still read, because
/// closing on it could cost the client the reason.
pub(super) struct Body(Option<BodyDataStream<Incoming>>);

impl Body {
    pub(super) fn new(body: Incoming) -> Self {
        Body(Some(BodyDataStream::new(body)))
    }
}

/// Refuse a request without reading what it needs.
pub(crate) fn unread(request: hyper::Request<Incoming>) {
    drop(Body::new(request.into_body()));
}

impl Stream for Body {
    type Item = std::result::Result<Bytes, hyper::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(body) = &mut self.0 else { return Poll::Ready(None) };
        let next = ready!(body.poll_next_unpin(context));
        if !matches!(next, Some(Ok(_))) {
            self.0 = None;
        }
        Poll::Ready(next)
    }
}

impl Drop for Body {
    fn drop(&mut self) {
        let (Some(mut body), Ok(runtime)) = (self.0.take(), tokio::runtime::Handle::try_current()) else {
            return;
        };
        let (mut left, limit) = REFUSED;
        runtime.spawn(tokio::time::timeout(limit, async move {
            while let Some(Ok(chunk)) = body.next().await {
                left = left.saturating_sub(chunk.len());
                if left == 0 {
                    break;
                }
            }
        }));
    }
}

/// Decode `name` with its JSON body once. Returns that body and what follows it.
pub(crate) async fn decode<E: std::fmt::Display>(
    name: &str,
    body: &mut (impl Stream<Item = std::result::Result<Bytes, E>> + Unpin),
) -> Result<(Operation, Vec<u8>, Bytes)> {
    let missing = || Error::NotFound(format!("no such operation: {name}"));
    if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(missing());
    }
    // An upload's JSON ends at the first newline; any other body is one value.
    let (json, rest) = head(body, matches!(name, "Edit" | "BlobPut")).await?;
    let text = std::str::from_utf8(&json).map_err(|_| invalid("expected UTF-8 JSON"))?.trim();
    let tagged = if text.is_empty() { format!("\"{name}\"") } else { format!("{{\"{name}\":{text}}}") };
    let operation: Operation = serde_json::from_str(&tagged).map_err(|error| {
        let error = error.to_string();
        if error.starts_with(&format!("unknown variant `{name}`")) {
            missing()
        } else {
            invalid(format!("{name}: {error}"))
        }
    })?;
    if exposed(&operation) { Ok((operation, json, rest)) } else { Err(missing()) }
}

/// Keep this match exhaustive. A new operation must choose whether SDKs may
/// submit it or it is a step between `tl` processes.
fn exposed(operation: &Operation) -> bool {
    use Operation::*;
    match operation {
        Maintenance(_) | Doctor { .. } | Resources | Permissions | Inspect { .. } | PlanInputs(_) | Plan(_) | Run(_)
        | Retry(_) | Edit(_) | Observe { .. } | CancelRun(_) | SnapshotTables { .. } | Tags { .. }
        | Failures { .. } | ChangeTag { .. } | Branches | ChangeBranch { .. } | Log { .. } | Sql { .. }
        | Health { .. } | Schema { .. } | Subscribe(_) | Watch(_) | BlobPut(_) | BlobSign(_) | RunContinuous(_)
        | Telemetry | OnlineServices | PlanFingerprint { .. } | PlanFiles { .. } | Editor { .. } | Changes(_) | BranchHeads { .. }
        | OpenActor(_) | Storage(_) | Service { .. } | Program(_) | Remove(_) | Tokens(_) | Secrets(_) => true,
        // Steps of a transfer between stores, which one of them drives.
        Delegate { .. } | Receive { .. } | ExportSource(_) | Tracked(_) | Pull(_) | Federated(..) | Offer(_)
        | Import(..) | Promote(_) | Track { .. } | StageSource(_)
        // Listeners and streams of one `tl` session.
        | Ui { .. } | App(_) | Cancel | StepDown => false,
    }
}

/// The key of a change the client may send again (`tl_run::Once`).
pub(super) fn repeats(headers: &hyper::HeaderMap) -> Result<Option<&str>> {
    let Some(key) = headers.get("idempotency-key") else { return Ok(None) };
    let key = key.to_str().ok().filter(|key| (16..=128).contains(&key.len()));
    key.map(Some).ok_or_else(|| invalid("an idempotency key has 16 to 128 visible characters"))
}

/// The request that resumes a paused edit (`parked`).
pub(super) const CONTINUE: &str = "Continue";

pub(super) async fn resumed<E: std::fmt::Display>(
    body: &mut (impl Stream<Item = std::result::Result<Bytes, E>> + Unpin),
) -> Result<(String, Bytes)> {
    let (json, rest) = head(body, true).await?;
    let id = serde_json::from_slice(&json).map_err(|_| invalid("Continue: expected the edit's name"))?;
    Ok((id, rest))
}

/// A request that is one JSON value and no operation of the project.
pub(super) async fn value<T: serde::de::DeserializeOwned, E: std::fmt::Display>(
    name: &str,
    body: &mut (impl Stream<Item = std::result::Result<Bytes, E>> + Unpin),
) -> Result<T> {
    let (json, _) = head(body, false).await?;
    serde_json::from_slice(&json).map_err(|error| invalid(format!("{name}: {error}")))
}

async fn head<E: std::fmt::Display>(
    body: &mut (impl Stream<Item = std::result::Result<Bytes, E>> + Unpin),
    first_line: bool,
) -> Result<(Vec<u8>, Bytes)> {
    let (mut json, mut rest) = (Vec::new(), Bytes::new());
    while let Some(mut chunk) =
        body.next().await.transpose().map_err(|e| runtime(format!("interrupted request: {e}")))?
    {
        let end = first_line.then(|| chunk.iter().position(|&b| b == b'\n')).flatten();
        if let Some(end) = end {
            rest = chunk.split_off(end + 1);
        }
        json.extend_from_slice(&chunk);
        if json.len() > REQUEST_BYTES {
            return Err(invalid("a request may hold at most 16 MiB of JSON"));
        }
        if end.is_some() {
            break;
        }
    }
    Ok((json, rest))
}
