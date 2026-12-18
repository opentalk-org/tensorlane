//! Collect completed transitions independently of the next method, which can
//! block until the client observes the previous answer. One seal, then replies.
use super::{LIMIT, wire, write};
use serde::de::IgnoredAny;
use tl_core::{Result, invalid, runtime};
use tl_store::{ActorCall, ActorJournal};
use tokio::{
    io::{AsyncReadExt, AsyncWrite},
    net::{UnixStream, unix::ReadHalf},
    sync::{Semaphore, SemaphorePermit, mpsc},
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

pub(super) async fn replay(peer: &mut UnixStream, log: &mut impl ActorJournal) -> Result<()> {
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
                let (tag, reply) =
                    log.lookup(seq, &request).await?.ok_or_else(|| invalid("missing actor reply"))?;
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

async fn drive<'a>(
    mut peer: ReadHalf<'_>,
    worker: &mut UnixStream,
    mut seq: u64,
    mut initial: usize,
    completed: mpsc::Sender<Pending<'a>>,
    credits: &'a Credits,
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
        if tag[0] != b'C' {
            return Err(invalid("expected an actor call"));
        }
        let len = peer.read_u32().await.map_err(runtime)?;
        if len == 0 || len as usize > LIMIT {
            return Err(invalid("invalid actor call size"));
        }
        let slot = credits.slots.acquire().await.map_err(runtime)?;
        let args = credits.requests.acquire_many(len).await.map_err(runtime)?;
        let available = BATCH
            .checked_sub(HEAD + initial + RECORD + len as usize)
            .ok_or_else(|| invalid("actor transition exceeds the grant"))?;
        let mut wire = credits.wire.acquire_many(len + RECORD as u32).await.map_err(runtime)?;
        let mut request = vec![0; len as usize];
        peer.read_exact(&mut request).await.map_err(runtime)?;
        if sequence(&request)? != seq {
            return Err(invalid("actor call out of order"));
        }
        write(worker, b'C', &request).await?;
        let tag = worker.read_u8().await.map_err(runtime)?;
        let limit = available.min(LIMIT);
        let mut reply_budget = credits.wire.acquire_many(limit as u32).await.map_err(runtime)?;
        let reply = wire::read(worker, limit).await?;
        drop(reply_budget.split(limit - reply.len()));
        wire.merge(reply_budget);
        let valid = match tag {
            b'V' => serde_json::from_slice::<(u64, IgnoredAny)>(&reply).is_ok_and(|(n, _)| n == seq),
            b'E' => serde_json::from_slice::<(u64, &str, String)>(&reply).is_ok_and(|(n, _, _)| n == seq),
            _ => false,
        };
        if !valid {
            return Err(invalid("invalid actor reply"));
        }
        let limit = (available - reply.len()).min(LIMIT);
        let mut state_budget = credits.wire.acquire_many(limit as u32).await.map_err(runtime)?;
        let state = state(worker, limit).await?;
        drop(state_budget.split(limit - state.len()));
        wire.merge(state_budget);
        initial = state.len();
        let call = ActorCall { request, tag, reply, state };
        completed
            .send(Pending { call, permits: [slot, args, wire] })
            .await
            .map_err(|_| runtime("actor delivery closed"))?;
        seq = seq.checked_add(1).ok_or_else(|| invalid("actor sequence exhausted"))?;
    }
}

async fn release(
    mut peer: impl AsyncWrite + Unpin,
    log: &mut impl ActorJournal,
    mut prior: Vec<u8>,
    mut completed: mpsc::Receiver<Pending<'_>>,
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
        log.seal(log.next(), &prior, &calls).await?;
        prior = std::mem::take(&mut calls.last_mut().unwrap().state);
        for call in calls.drain(..) {
            write(&mut peer, call.tag, &call.reply).await?;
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
) -> Result<()> {
    let credits =
        Credits { slots: Semaphore::new(64), requests: Semaphore::new(LIMIT), wire: Semaphore::new(BATCH) };
    let (writer, reader) = mpsc::channel(64);
    let (input, output) = peer.split();
    tokio::try_join!(
        drive(input, worker, log.next(), state.len(), writer, &credits),
        release(output, log, state, reader)
    )?;
    Ok(())
}
