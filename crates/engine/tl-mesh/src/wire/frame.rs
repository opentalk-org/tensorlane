//! Frames of a stream: a fixed header, then its bytes. Requests and replies are frames of CBOR.
use bytes::{BufMut, Bytes, BytesMut};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tl_core::{Error, runtime};
use tl_types::{decode_cbor, encode_cbor};

use super::stream::{Broken, Reader, SendStream, Wire, lost};
use crate::credit::Credit;
use crate::payload::{Form, MAX_PAYLOAD};

/// Payloads travel in fragments of at most this size, so that a large one shares its connection.
pub(crate) const MAX_FRAGMENT: usize = 1 << 20;
const MAX_CONTROL: usize = 64 << 20;
const HEADER: usize = 24;
/// Payloads up to this size share one buffer with their header.
const SMALL: usize = 4096;

const LAST: u8 = 1;
const CONTROL: u8 = 16;
const CREDIT: u8 = 17;

/// One fragment of a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Fragment {
    pub form: Form,
    /// The stream ends after this payload.
    pub last: bool,
    pub seq: u64,
    pub len: usize,
    /// Length of the whole payload.
    pub total: u64,
}

fn header(tag: u8, flags: u8, len: usize, first: u64, second: u64) -> BytesMut {
    let mut out = BytesMut::with_capacity(HEADER + if len <= SMALL { len } else { 0 });
    out.put_u8(tag);
    out.put_u8(flags);
    out.put_u16_le(0);
    out.put_u32_le(len as u32);
    out.put_u64_le(first);
    out.put_u64_le(second);
    out
}

fn parse(header: &[u8]) -> (u8, u8, usize, u64, u64) {
    let word = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| header[at + i]));
    (header[0], header[1], (word(0) >> 32) as usize, word(8), word(16))
}

async fn write(out: &mut SendStream, mut head: BytesMut, body: Bytes) -> Wire<()> {
    if body.len() <= SMALL {
        head.extend_from_slice(&body);
        return out.send(head.freeze()).await;
    }
    out.send(head.freeze()).await?;
    out.send(body).await
}

pub(crate) async fn send_fragment(out: &mut SendStream, fragment: Fragment, body: Bytes) -> Wire<()> {
    let Fragment { form, last, seq, len, total } = fragment;
    write(out, header(form as u8, if last { LAST } else { 0 }, len, seq, total), body).await
}

/// The header of the next fragment, or `None` at the end of the stream. A producer that fails sends its
/// error in place of a fragment.
pub(crate) async fn read_fragment(from: &mut Reader) -> Wire<Option<Fragment>> {
    let Some(header) = from.exact(HEADER).await? else { return Ok(None) };
    let (tag, flags, len, seq, total) = parse(&header);
    if tag == CONTROL {
        return Err(Broken::Failed(read_body::<Error>(from, len).await?));
    }
    if len > MAX_FRAGMENT || total > MAX_PAYLOAD {
        return Err(runtime("oversized peer frame").into());
    }
    Ok(Some(Fragment { form: Form::from_tag(tag)?, last: flags & LAST != 0, seq, len, total }))
}

/// Return `credit` and confirm every payload before `next`.
pub(crate) async fn send_credit(out: &mut SendStream, next: u64, credit: Credit) -> Wire<()> {
    let mut frame = header(CREDIT, 0, 8, next, credit.frames);
    frame.put_u64_le(credit.bytes);
    out.send(frame.freeze()).await
}

pub(crate) async fn read_credit(from: &mut Reader) -> Wire<(u64, Credit)> {
    let ended = || Broken::Cancelled;
    let frame = from.exact(HEADER + 8).await?.ok_or_else(ended)?;
    let (tag, _, len, next, frames) = parse(&frame);
    if tag != CREDIT || len != 8 {
        return Err(runtime("expected a credit frame").into());
    }
    let bytes = u64::from_le_bytes(std::array::from_fn(|i| frame[HEADER + i]));
    Ok((next, Credit { frames, bytes }))
}

pub(crate) async fn send_control(out: &mut SendStream, message: &impl Serialize) -> Wire<()> {
    let body = Bytes::from(encode_cbor(message)?);
    if body.len() > MAX_CONTROL {
        return Err(runtime("oversized peer message").into());
    }
    write(out, header(CONTROL, 0, body.len(), 0, 0), body).await
}

pub(crate) async fn read_control<T: DeserializeOwned>(from: &mut Reader) -> Wire<T> {
    let ended = || lost("the stream ends before a message");
    let header = from.exact(HEADER).await?.ok_or_else(ended)?;
    let (tag, _, len, ..) = parse(&header);
    if tag != CONTROL {
        return Err(runtime("expected a peer message").into());
    }
    read_body(from, len).await
}

async fn read_body<T: DeserializeOwned>(from: &mut Reader, len: usize) -> Wire<T> {
    if len > MAX_CONTROL {
        return Err(runtime("oversized peer message").into());
    }
    let body = from.exact(len).await?.ok_or_else(|| lost("the stream ends inside a message"))?;
    Ok(decode_cbor(&body)?)
}
