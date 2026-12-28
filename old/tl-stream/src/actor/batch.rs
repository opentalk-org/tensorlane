//! One initial snapshot and a sequence of calls. Each resulting snapshot
//! is also the starting snapshot of the next call.
use super::ActorCall;
use bytes::Bytes;
use tl_core::{Error, Hash, Result, digest, invalid};
use tl_pack::MIB;
use tl_run::ArtifactId;

pub const ACTOR_BATCH_BYTES: usize = 128 * MIB;

pub fn actor_batch_id(data: &[u8]) -> ArtifactId {
    ArtifactId(digest("actor-batch-v1", [data]))
}

pub fn actor_state_hash(data: &[u8]) -> Hash {
    digest("actor-state-v1", [data])
}

pub fn encode_actor_batch(initial: &[u8], calls: &[ActorCall]) -> Result<Bytes> {
    if !(1..=64).contains(&calls.len()) {
        return Err(invalid("expected one to 64 actor calls"));
    }
    let parts = std::iter::once(initial).chain(calls.iter().flat_map(|call| {
        [call.request.as_slice(), std::slice::from_ref(&call.tag), &call.reply, &call.state]
    }));
    let mut size = 0;
    for part in parts.clone() {
        if part.is_empty() || part.len() > 64 * MIB || size > ACTOR_BATCH_BYTES - 4 - part.len() {
            return Err(invalid("invalid actor record size"));
        }
        size += 4 + part.len();
    }
    if calls.iter().any(|c| !matches!(c.tag, b'V' | b'E')) {
        return Err(invalid("invalid actor reply tag"));
    }
    let mut out = Vec::with_capacity(size);
    for part in parts {
        out.extend_from_slice(&(part.len() as u32).to_be_bytes());
        out.extend_from_slice(part);
    }
    Ok(out.into())
}

fn take<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let (header, tail) = input.split_first_chunk::<4>().ok_or(Error::PlanStale)?;
    let size = u32::from_be_bytes(*header) as usize;
    let (frame, rest) = tail.split_at_checked(size).ok_or(Error::PlanStale)?;
    *input = rest;
    Ok(frame)
}

type View<'a> = (&'a [u8], u8, &'a [u8], &'a [u8]);
pub fn find_actor_call(mut bytes: &[u8], count: u64, wanted: u64) -> Result<View<'_>> {
    take(&mut bytes)?;
    for index in 0..count {
        let request = take(&mut bytes)?;
        let [tag] = take(&mut bytes)? else { return Err(Error::PlanStale) };
        let reply = take(&mut bytes)?;
        let state = take(&mut bytes)?;
        if index == wanted {
            return Ok((request, *tag, reply, state));
        }
    }
    Err(Error::PlanStale)
}
