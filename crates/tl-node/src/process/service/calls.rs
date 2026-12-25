//! Collect completed transitions independently of the next method, which can
//! block until the client observes the previous answer. One seal, then replies.
use super::{LIMIT, Service, wire, write};
use serde::de::IgnoredAny;
use tl_core::{Result, invalid, runtime};
use tl_stream::{ActorCall, ActorJournal};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::{UnixStream, unix::ReadHalf},
    sync::{Mutex, Semaphore, SemaphorePermit, mpsc},
};

// The grant stores one initial state plus length-framed requests, tags,
// replies and resulting states. Reserve before reading each field. Exclude
// oversized transitions even when every individual frame would fit.
const BATCH: usize = 2 * LIMIT;
const HEAD: usize = 4;
const RECORD: usize = 17;

fn sequence(body: &[u8]) -> Result<u64> {
    let digits = body.strip_prefix(b"[").unwrap_or_default();
    let end =
        digits.iter().take(21).position(|v| *v == b',').ok_or_else(|| invalid("missing call sequence"))?;
    serde_json::from_slice(&digits[..end]).map_err(|_| invalid("invalid call sequence"))
}

pub(super) async fn replay(
    peer: &mut UnixStream,
    log: &mut impl ActorJournal,
    service: &Service,
) -> Result<()> {
    let mut previous = None;
    for _ in 0..=64 {
        match peer.read_u8().await.map_err(runtime)? {
            b'S' => return Ok(()),
            b'L' => {
                let request = wire::read(peer, LIMIT).await?;
                let seq = sequence(&request)?;
                if seq >= log.next() || previous.is_some_and(|p| seq != p + 1) {
                    return Err(invalid("unexpected replay sequence"));
                }
                let (tag, reply) = log
                    .lookup(seq, &service.request(request))
                    .await?
                    .ok_or_else(|| invalid("missing actor reply"))?;
                let reply = service.open(&format!("reply/{seq}/{tag}"), reply)?;
                write(peer, tag, &reply).await?;
                previous = Some(seq);
            }
            _ => return Err(invalid("invalid actor replay frame")),
        }
    }
    Err(invalid("too many replayed calls"))
}

pub(super) async fn state(worker: &mut UnixStream, limit: usize) -> Result<Vec<u8>> {
    if worker.read_u8().await.map_err(runtime)? != b'J' {
        return Err(invalid("missing worker state"));
    }
    let body = wire::read(worker, limit).await?;
    if body.first() != Some(&b'{') || serde_json::from_slice::<IgnoredAny>(&body).is_err() {
        return Err(invalid("invalid actor state"));
    }
    Ok(body)
}

struct Pending<'a> {
    call: ActorCall,
    permits: [SemaphorePermit<'a>; 3],
}

struct Credits {
    slots: Semaphore,
    requests: Semaphore,
    wire: Semaphore,
}

/// Pass on the values of a streamed argument until the client ends them.
async fn input(peer: &mut ReadHalf<'_>, worker: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
    loop {
        let tag = peer.read_u8().await.map_err(runtime)?;
        if !matches!(tag, b'I' | b'Z') {
            return Err(invalid("expected an actor argument value"));
        }
        write(worker, tag, &wire::read(peer, LIMIT).await?).await?;
        if tag == b'Z' {
            return Ok(());
        }
    }
}

/// Pass on what the method yields, before its transition is sealed: a reader
/// that waited for the seal would wait for the whole stream. `Q` asks the
/// client to stop its input. Returns the tag of the final reply.
async fn yields(
    worker: &mut (impl AsyncRead + Unpin),
    peer: &Mutex<impl AsyncWrite + Unpin>,
    seq: u64,
) -> Result<u8> {
    loop {
        let tag = worker.read_u8().await.map_err(runtime)?;
        if !matches!(tag, b'Y' | b'Q') {
            return Ok(tag);
        }
        let body = wire::read(worker, LIMIT).await?;
        let own = |(n, _): (u64, IgnoredAny)| n == seq;
        if tag == b'Y' && !serde_json::from_slice(&body).is_ok_and(own) {
            return Err(invalid("invalid actor value"));
        }
        write(&mut *peer.lock().await, tag, &body).await?;
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive<'a>(
    mut peer: ReadHalf<'_>,
    out: &Mutex<impl AsyncWrite + Unpin>,
    worker: &mut UnixStream,
    mut seq: u64,
    mut initial: usize,
    completed: mpsc::Sender<Pending<'a>>,
    credits: &'a Credits,
    service: &Service,
) -> Result<()> {
    loop {
        // A dead worker must be visible to an idle handle before its next call.
        let mut tag = [0];
        let mut unsolicited = [0];
        let count = tokio::select! {
            biased;
            _ = worker.read(&mut unsolicited)=>return Err(runtime("actor worker exited or emitted unsolicited data")),
            message=peer.read(&mut tag)=>message.map_err(runtime)?,
        };
        if count == 0 {
            return Ok(());
        }
        let streamed = tag[0] == b'N';
        if !streamed && tag[0] != b'C' {
            return Err(invalid("expected an actor call"));
        }
        let len = peer.read_u32().await.map_err(runtime)?;
        if len == 0 || len as usize > LIMIT {
            return Err(invalid("invalid actor call size"));
        }
        let slot = credits.slots.acquire().await.map_err(runtime)?;
        let args = credits.requests.acquire_many(len).await.map_err(runtime)?;
        let stored = if service.confidential() { len.max(32) } else { len };
        let available = BATCH
            .checked_sub(HEAD + initial + RECORD + stored as usize)
            .ok_or_else(|| invalid("actor transition exceeds the grant"))?;
        let mut wire = credits.wire.acquire_many(stored + RECORD as u32).await.map_err(runtime)?;
        let mut request = vec![0; len as usize];
        peer.read_exact(&mut request).await.map_err(runtime)?;
        if sequence(&request)? != seq {
            return Err(invalid("actor call out of order"));
        }
        let next = seq.checked_add(1).ok_or_else(|| invalid("actor sequence exhausted"))?;
        write(worker, tag[0], &request).await?;
        let request = service.request(request);
        let tag = if streamed {
            let (mut from, mut to) = worker.split();
            tokio::try_join!(yields(&mut from, out, seq), input(&mut peer, &mut to))?.0
        } else {
            yields(worker, out, seq).await?
        };
        let limit = available.min(LIMIT);
        let mut reply_budget = credits.wire.acquire_many(limit as u32).await.map_err(runtime)?;
        let mut reply = wire::read(worker, limit).await?;
        let valid = match tag {
            b'V' => serde_json::from_slice::<(u64, IgnoredAny)>(&reply).is_ok_and(|(n, _)| n == seq),
            b'E' => serde_json::from_slice::<(u64, String, String)>(&reply).is_ok_and(|(n, _, _)| n == seq),
            _ => false,
        };
        if !valid {
            return Err(invalid("invalid actor reply"));
        }
        if service.confidential() && tag == b'E' {
            reply = serde_json::to_vec(&(seq, "RuntimeError", "actor call with secret failed"))
                .map_err(runtime)?;
        }
        let reply = service.seal(&format!("reply/{seq}/{tag}"), reply, limit)?;
        drop(reply_budget.split(limit - reply.len()));
        wire.merge(reply_budget);
        let limit = (available - reply.len()).min(LIMIT);
        let mut state_budget = credits.wire.acquire_many(limit as u32).await.map_err(runtime)?;
        let state = service.seal(&format!("state/{next}"), state(worker, limit).await?, limit)?;
        drop(state_budget.split(limit - state.len()));
        wire.merge(state_budget);
        initial = state.len();
        let call = ActorCall { request, tag, reply, state };
        completed
            .send(Pending { call, permits: [slot, args, wire] })
            .await
            .map_err(|_| runtime("actor delivery closed"))?;
        seq = next;
    }
}

async fn release(
    peer: &Mutex<impl AsyncWrite + Unpin>,
    log: &mut impl ActorJournal,
    mut prior: Vec<u8>,
    mut completed: mpsc::Receiver<Pending<'_>>,
    service: &Service,
) -> Result<()> {
    let mut calls = Vec::new();
    let mut permits = Vec::new();
    let mut queued = None;
    while let Some(first) = match queued.take() {
        Some(item) => Some(item),
        None => completed.recv().await,
    } {
        let mut bytes = HEAD + prior.len();
        let mut item = Some(first);
        while let Some(pending) = item {
            let width = pending.permits[2].num_permits();
            if bytes + width > BATCH {
                if calls.is_empty() {
                    return Err(invalid("actor transition exceeds the grant"));
                }
                queued = Some(pending);
                break;
            }
            bytes += width;
            calls.push(pending.call);
            permits.push(pending.permits);
            item = completed.try_recv().ok();
        }
        let start = log.next();
        log.seal(start, &prior, &calls).await?;
        prior = std::mem::take(&mut calls.last_mut().unwrap().state);
        for (seq, call) in (start..).zip(calls.drain(..)) {
            let reply = service.open(&format!("reply/{seq}/{}", call.tag), call.reply)?;
            write(&mut *peer.lock().await, call.tag, &reply).await?;
        }
        permits.clear();
    }
    Ok(())
}

pub(super) async fn run(
    peer: &mut UnixStream,
    worker: &mut UnixStream,
    log: &mut impl ActorJournal,
    state: Vec<u8>,
    service: &Service,
) -> Result<()> {
    let credits =
        Credits { slots: Semaphore::new(64), requests: Semaphore::new(LIMIT), wire: Semaphore::new(BATCH) };
    let (writer, reader) = mpsc::channel(64);
    let (input, output) = peer.split();
    let output = Mutex::new(output);
    tokio::try_join!(
        drive(input, &output, worker, log.next(), state.len(), writer, &credits, service),
        release(&output, log, state, reader, service)
    )?;
    Ok(())
}
