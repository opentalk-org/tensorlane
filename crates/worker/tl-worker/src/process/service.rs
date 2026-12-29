//! One call of an actor method, from the state before it to the state after it.
use std::future::ready;
use std::pin::pin;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_exec::Feed;
use tl_graph::CallSpec;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::Notify;

use super::frame::{CONTROL, TEXT, expect_end, receive_record, send_record};
use super::journal::is_state;

/// Largest state, request or reply.
const RECORD: usize = 64 << 20;

pub(super) struct Request<'a> {
    pub call: &'a CallSpec,
    /// State after the calls before this one. None starts with a new instance.
    pub state: Option<&'a [u8]>,
    pub method: &'a str,
    /// JSON `[args, kwargs]`.
    pub payload: &'a [u8],
    pub feed: Option<Feed>,
}

/// Why a call has no result.
pub(super) enum Failure {
    /// The caller's own stream failed.
    Caller(Error),
    Actor(Error),
}

type Reply<T> = std::result::Result<T, Failure>;

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::Actor(error)
    }
}

pub(super) struct Response {
    pub state: Vec<u8>,
    /// JSON of the result, or an array of everything that a generator yielded to nobody else.
    pub reply: Vec<u8>,
}

#[derive(Deserialize)]
struct Method {
    yields: bool,
}

/// `[sequence, value]`, with the value as it was written.
type Numbered<'a> = (u64, &'a RawValue);

fn parse<'a, T: Deserialize<'a>>(record: &'a [u8]) -> Result<T> {
    serde_json::from_slice(record).map_err(runtime)
}

fn numbered(record: &[u8], seq: u64) -> Result<&[u8]> {
    let (found, value): Numbered<'_> = parse(record)?;
    if found == seq { Ok(value.get().as_bytes()) } else { Err(runtime("the actor answered another call")) }
}

/// The caller drops the process afterwards, whatever this returns.
pub(super) async fn invoke(
    socket: &mut UnixStream,
    request: Request<'_>,
    limit: Option<Duration>,
) -> Reply<Response> {
    let exchange = exchange(socket, request);
    match limit {
        None => exchange.await,
        Some(limit) => tokio::time::timeout(limit, exchange)
            .await
            .map_err(|_| Error::Call("the actor call timed out".into()))?,
    }
}

async fn exchange(socket: &mut UnixStream, request: Request<'_>) -> Reply<Response> {
    let Request { call, state, method, payload, feed } = request;
    // Nothing of a request that is too large is parsed or copied.
    if payload.len() > RECORD {
        return Err(too_large().into());
    }
    // A session has one call, so its number only says whether a state precedes it.
    let seq = u64::from(state.is_some());
    let (args, kwargs): (Vec<&RawValue>, Map<String, &RawValue>) = parse(payload)?;
    send_record(socket, &serde_json::to_vec(call).map_err(runtime)?).await?;
    socket.write_u64(seq).await.map_err(runtime)?;
    if let Some(state) = state {
        send_record(socket, state).await?;
    }
    let methods = match socket.read_u8().await.map_err(runtime)? {
        b'M' => receive_record(socket, CONTROL).await?,
        b'E' => return Err(raised(receive_record(socket, TEXT).await?).into()),
        _ => return Err(runtime("the actor did not start").into()),
    };
    let restored = receive_state(socket).await?;
    if state.is_some_and(|state| state != restored) {
        return Err(runtime("the actor restored another state").into());
    }
    let methods: Map<String, Method> = parse(&methods)?;
    let yields = methods.get(method).ok_or_else(|| Error::NotFound(format!("actor method {method}")))?.yields;

    let reply = match feed {
        None => {
            let body = envelope(&(seq, method, args, kwargs))?;
            socket.write_u8(b'C').await.map_err(runtime)?;
            send_record(socket, &body).await?;
            collected(socket, seq, yields).await?
        }
        Some(Feed { field, values, yields: mut reader }) => {
            if kwargs.contains_key(&field) {
                return Err(invalid(format!("the argument {field} is both a value and a stream")).into());
            }
            let body = envelope(&(seq, method, args, kwargs, field))?;
            socket.write_u8(b'N').await.map_err(runtime)?;
            send_record(socket, &body).await?;
            // The method may yield before it has read everything, and read on only once that was taken.
            let (mut from, mut to) = socket.split();
            let enough = Notify::new();
            let mut answer = pin!(answers(&mut from, seq, yields, &enough, &mut reader));
            let mut fed = pin!(feed_values(&mut to, values, &enough));
            // An answer ends the call, whatever is left of the values.
            tokio::select! {
                biased;
                reply = &mut answer => reply?,
                sent = &mut fed => {
                    sent?;
                    answer.await?
                }
            }
        }
    };
    let state = receive_state(socket).await?;
    socket.shutdown().await.map_err(runtime)?;
    if socket.read_u8().await.map_err(runtime)? != b'D' {
        return Err(runtime("the actor did not end its session").into());
    }
    expect_end(socket).await?;
    Ok(Response { state, reply })
}

fn too_large() -> Error {
    invalid("the arguments of an actor call are larger than 64 MiB")
}

/// The record of a call. What surrounds the arguments counts too.
fn envelope(call: &impl Serialize) -> Result<Vec<u8>> {
    let record = serde_json::to_vec(call).map_err(runtime)?;
    if record.len() > RECORD { Err(too_large()) } else { Ok(record) }
}

/// The result of a call, or everything that it yielded.
async fn collected(socket: &mut UnixStream, seq: u64, yields: bool) -> Reply<Vec<u8>> {
    let mut values = b"[".to_vec();
    let mut collect = |value: Vec<u8>| -> BoxFuture<'static, Result<()>> {
        if values.len() > 1 {
            values.push(b',');
        }
        values.extend(value);
        // The closing bracket still follows.
        let fits = values.len() < RECORD;
        let result =
            fits.then_some(()).ok_or_else(|| Error::Call("the actor yielded more than 64 MiB".into()));
        Box::pin(ready(result))
    };
    let result = answers(socket, seq, yields, &Notify::new(), &mut collect).await?;
    values.push(b']');
    Ok(if yields { values } else { result })
}

/// Hand on what the method yields, up to its result. The method can tell that it has read `enough`.
async fn answers(
    socket: &mut (impl AsyncRead + Unpin),
    seq: u64,
    yields: bool,
    enough: &Notify,
    reader: &mut (dyn FnMut(Vec<u8>) -> BoxFuture<'static, Result<()>> + Send),
) -> Reply<Vec<u8>> {
    loop {
        let tag = socket.read_u8().await.map_err(runtime)?;
        let record = receive_record(socket, RECORD).await?;
        match tag {
            b'Y' if yields => reader(numbered(&record, seq)?.to_vec()).await.map_err(Failure::Caller)?,
            b'Q' => enough.notify_one(),
            b'V' => return Ok(numbered(&record, seq)?.to_vec()),
            b'E' => {
                let (found, kind, message): (u64, String, String) = parse(&record)?;
                if found != seq {
                    return Err(runtime("the actor answered another call").into());
                }
                return Err(Error::Call(format!("{kind}: {message}")).into());
            }
            _ => return Err(runtime("unexpected actor record").into()),
        }
    }
}

/// Send the values of a streamed argument and then its end. An actor that has read `enough` still takes everything
/// up to that end before it answers, so a record under way is finished and the end follows it.
async fn feed_values(
    socket: &mut (impl AsyncWrite + Unpin),
    mut values: BoxStream<'static, Result<Vec<u8>>>,
    enough: &Notify,
) -> Reply<()> {
    loop {
        let next = tokio::select! {
            biased;
            () = enough.notified() => None,
            next = values.next() => next,
        };
        let Some(value) = next.transpose().map_err(Failure::Caller)? else { break };
        // The two brackets around it count too.
        if value.len() > RECORD - 2 {
            return Err(Failure::Caller(invalid("a value of a streamed argument is larger than 64 MiB")));
        }
        let value: &RawValue = parse(&value).map_err(Failure::Caller)?;
        let record = serde_json::to_vec(&[value]).map_err(runtime)?;
        if send_tagged(socket, b'I', &record).await.is_err() {
            // The actor reads no more. What it sent last says why.
            return Ok(());
        }
    }
    let _unread = send_tagged(socket, b'Z', b"0").await;
    Ok(())
}

async fn send_tagged(socket: &mut (impl AsyncWrite + Unpin), tag: u8, record: &[u8]) -> Result<()> {
    socket.write_u8(tag).await.map_err(runtime)?;
    send_record(socket, record).await
}

fn raised(message: Vec<u8>) -> Error {
    Error::Call(String::from_utf8_lossy(&message).into_owned())
}

async fn receive_state(socket: &mut UnixStream) -> Result<Vec<u8>> {
    match socket.read_u8().await.map_err(runtime)? {
        b'J' => {}
        b'E' => return Err(raised(receive_record(socket, TEXT).await?)),
        _ => return Err(runtime("the actor sent no state")),
    }
    let state = receive_record(socket, RECORD).await?;
    if is_state(&state) { Ok(state) } else { Err(runtime("the actor sent an invalid state")) }
}

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
