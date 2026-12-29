//! One call of an actor method, from the state before it to the state after it.
use std::time::Duration;

use serde::Deserialize;
use serde_json::value::RawValue;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_graph::CallSpec;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::frame::{CONTROL, TEXT, expect_end, receive_record, send_record};
use super::journal::is_state;

/// Largest state, request or reply.
const RECORD: usize = 64 << 20;

pub(super) struct Request<'a> {
    pub call: &'a CallSpec,
    /// Calls before this one.
    pub seq: u64,
    /// State after those calls. None before the first one.
    pub state: Option<&'a [u8]>,
    pub method: &'a str,
    /// JSON `[args, kwargs]`.
    pub payload: &'a [u8],
}

pub(super) struct Response {
    pub state: Vec<u8>,
    /// JSON of the result, or an array of everything that a generator yielded.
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
) -> Result<Response> {
    let exchange = exchange(socket, request);
    match limit {
        None => exchange.await,
        Some(limit) => tokio::time::timeout(limit, exchange)
            .await
            .map_err(|_| Error::Call("the actor call timed out".into()))?,
    }
}

async fn exchange(socket: &mut UnixStream, request: Request<'_>) -> Result<Response> {
    let Request { call, seq, state, method, payload } = request;
    let (args, kwargs): (Vec<&RawValue>, Map<String, &RawValue>) = parse(payload)?;
    if state.is_some() != (seq > 0) {
        return Err(invalid("an actor has a state exactly after its first call"));
    }
    send_record(socket, &serde_json::to_vec(call).map_err(runtime)?).await?;
    socket.write_u64(seq).await.map_err(runtime)?;
    if let Some(state) = state {
        send_record(socket, state).await?;
    }
    let methods = match socket.read_u8().await.map_err(runtime)? {
        b'M' => receive_record(socket, CONTROL).await?,
        b'E' => return Err(raised(receive_record(socket, TEXT).await?)),
        _ => return Err(runtime("the actor did not start")),
    };
    let restored = receive_state(socket).await?;
    if state.is_some_and(|state| state != restored) {
        return Err(runtime("the actor restored another state"));
    }
    let methods: Map<String, Method> = parse(&methods)?;
    let yields = methods.get(method).ok_or_else(|| Error::NotFound(format!("actor method {method}")))?.yields;

    let body = serde_json::to_vec(&(seq, method, args, kwargs)).map_err(runtime)?;
    socket.write_u8(b'C').await.map_err(runtime)?;
    send_record(socket, &body).await?;
    let mut values = b"[".to_vec();
    let result = loop {
        let tag = socket.read_u8().await.map_err(runtime)?;
        let record = receive_record(socket, RECORD).await?;
        match tag {
            b'Y' if yields => {
                if values.len() > 1 {
                    values.push(b',');
                }
                values.extend(numbered(&record, seq)?);
                if values.len() > RECORD {
                    return Err(Error::Call("the actor yielded more than 64 MiB".into()));
                }
            }
            b'V' => break numbered(&record, seq)?.to_vec(),
            b'E' => {
                let (found, kind, message): (u64, String, String) = parse(&record)?;
                if found != seq {
                    return Err(runtime("the actor answered another call"));
                }
                return Err(Error::Call(format!("{kind}: {message}")));
            }
            _ => return Err(runtime("unexpected actor record")),
        }
    };
    let state = receive_state(socket).await?;
    socket.shutdown().await.map_err(runtime)?;
    if socket.read_u8().await.map_err(runtime)? != b'D' {
        return Err(runtime("the actor did not end its session"));
    }
    expect_end(socket).await?;
    values.push(b']');
    Ok(Response { state, reply: if yields { values } else { result } })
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
