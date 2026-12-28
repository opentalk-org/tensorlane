//! Combine only already queued small messages. A single message never waits
//! for another. Keep separate receive allocations: a held 1-byte message must
//! not retain the entire packet after its siblings return their credit.
use super::{Lane, Payload};
use crate::{Credit, flow::State};
use tl_core::{Result, runtime};

const LIMIT: usize = 16 << 10;
const SMALL: u64 = 1024;
const MAX: u32 = 64;

// A Bytes owner may release another channel in its destructor. Move
// ownership out of the queue before encoding or dropping it.
#[derive(Default)]
pub(super) struct Packet {
    frames: Vec<Payload>,
    encoded: Vec<u8>,
}

impl Packet {
    pub fn encode(&mut self) -> &[u8] {
        self.encoded.clear();
        for frame in self.frames.drain(..) {
            let Payload::Bytes(bytes) = frame else { unreachable!() };
            self.encoded.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
            self.encoded.extend_from_slice(&bytes);
        }
        &self.encoded
    }
}

pub(super) fn gather(state: &mut State<Payload>, packet: &mut Packet) -> Option<Credit> {
    let queue = &mut state.sides[0].queue;
    if queue.len() < 2
        || !queue.iter().take(2).all(|(item, size)| matches!(item, Payload::Bytes(_)) && *size <= SMALL)
    {
        return None;
    }
    let mut total = 0;
    let mut group = Credit::default();
    while let Some((Payload::Bytes(bytes), size)) = queue.front() {
        if *size > SMALL || group.frames >= MAX || total + 2 + bytes.len() > LIMIT {
            break;
        }
        total += 2 + bytes.len();
        group.frames += 1;
        group.bytes += size;
        packet.frames.push(queue.pop_front().unwrap().0);
    }
    state.sent.frames += group.frames;
    state.sent.bytes += group.bytes;
    Some(group)
}

pub(super) fn length(link: &Lane, count: u32, total: u64) -> Result<usize> {
    if !(2..=MAX).contains(&count) || total > LIMIT as u64 || total as usize + 2 * count as usize > LIMIT {
        return Err(runtime("invalid peer packet length"));
    }
    let state = link.state.lock().unwrap();
    let side = &state.sides[1];
    if side.finished || side.free.frames < count || side.free.bytes < total {
        return Err(runtime("packet after finish or beyond credit"));
    }
    // Only the reader spends credit. The writer may add to it while reading
    // this packet. Reserve per message below to consume the pool in step.
    Ok(total as usize + 2 * count as usize)
}

pub(super) fn deliver(link: &Lane, count: u32, mut packet: &[u8]) -> Result<()> {
    let mut state = link.state.lock().unwrap();
    if state.error.is_some() || state.detached {
        return Ok(());
    }
    let invalid = || runtime("invalid small frame length");
    let mut source = packet;
    for _ in 0..count {
        let (prefix, rest) = packet.split_first_chunk::<2>().ok_or_else(invalid)?;
        let len = u16::from_be_bytes(*prefix) as usize;
        if len > rest.len() || len as u64 > SMALL {
            return Err(invalid());
        }
        packet = &rest[len..];
    }
    if !packet.is_empty() {
        return Err(invalid());
    }
    for _ in 0..count {
        let size = u16::from_be_bytes([source[0], source[1]]) as usize;
        if !state.sides[1].free.reserve(size as u64) {
            return Err(runtime("packet exceeded available credit"));
        }
        let mut bytes = state.buffer(size as u64);
        bytes.extend_from_slice(&source[2..2 + size]);
        state.sides[1].queue.push_back((Payload::Bytes(bytes.freeze()), size as u64));
        source = &source[2 + size..];
    }
    if std::mem::take(&mut state.sides[1].waiting_read) {
        drop(state);
        link.ready[1].notify_waiters();
    }
    Ok(())
}
