//! Streams over any carrier.
//!
//! Stream ids carry the opener's side in the low bit, so both ends open without colliding; id 0 is
//! never a stream. Each direction of a stream numbers its data, close and failure by `seq`, and the
//! reader delivers them once, in seq order. A sender takes credit for each message's bytes from its
//! stream (`credit_of`) and its link (`LINK_CREDIT`); the reader grants it back when the
//! application receives the message. Credit grants and arena releases come from sync contexts
//! (`Drop`), so they go through the link's control queue, bounded by the credit and arena they
//! return. Every carrier delivers a stream's `Open` before its data.

use crate::{Faults, LINK_CREDIT, Out, Owed, credit_of, lost, permits};
use fg_model::wire::{Frame, Msg};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak, atomic::AtomicU64, atomic::Ordering::Relaxed};
use tokio::sync::{Notify, Semaphore, mpsc};

/// A link's sending half, its credit, and the streams its carrier delivers to.
pub(crate) struct Core {
    out: Out,
    side: u64,
    opened: AtomicU64,
    /// The open streams by id.
    pub(crate) halves: Mutex<HashMap<u64, Arc<Half>>>,
    pub(crate) credit: Semaphore,
    ctl: mpsc::UnboundedSender<Frame>,
    faults: Faults,
}

/// One stream end: its sending credit and seq, and its inbox. Its credit closes, and `stop`
/// wakes a send waiting on a hold, when the stream fails or the link is lost.
pub(crate) struct Half {
    credit: Semaphore,
    tx: tokio::sync::Mutex<Tx>,
    inbox: Mutex<Inbox>,
    ready: Notify,
    stop: Notify,
}

enum Tx {
    Open(u64),
    Ended,
}

/// Received items by seq; delivers each once, in order.
#[derive(Default)]
pub(crate) struct Inbox {
    next: u64,
    pending: BTreeMap<u64, Item>,
    end: Option<End>,
    lost: Option<String>,
    /// Device refs this side sent and the reader has not released, and those released since.
    held: BTreeSet<u64>,
    released: Vec<u64>,
}

pub(crate) enum Item {
    /// A message and its credit cost.
    Msg(Msg, u64),
    End(End),
}

pub(crate) enum End {
    Closed,
    Failed(String),
}

/// What a carrier delivers: a frame other than `Data`, or a data frame's stream, seq, decoded
/// message and credit cost.
pub(crate) enum Event {
    Frame(Frame),
    Msg(u64, u64, Msg, u64),
}

impl Inbox {
    /// Keeps `item` unless its seq was delivered or is already pending.
    pub(crate) fn put(&mut self, seq: u64, item: Item) {
        if seq >= self.next {
            self.pending.entry(seq).or_insert(item);
        }
    }

    /// Takes the device releases at the head of the inbox; returns the credit they took.
    fn releases(&mut self) -> u64 {
        let mut cost = 0;
        while let (None, Some(Item::Msg(Msg::Release(id), c))) = (&self.end, self.pending.get(&self.next)) {
            let (id, c) = (*id, *c);
            self.pending.remove(&self.next);
            self.next += 1;
            cost += u64::from(permits(c));
            if self.held.remove(&id) {
                self.released.push(id);
            }
        }
        cost
    }

    /// The peer ended its side, or the link is gone: every held ref is released.
    fn ended(&mut self) -> bool {
        let at_end = matches!(self.pending.get(&self.next), Some(Item::End(_)));
        let ended = at_end || self.end.is_some() || self.lost.is_some();
        if ended {
            let held = std::mem::take(&mut self.held);
            self.released.extend(held);
        }
        ended
    }

    /// The next message with its cost, the end of the stream, or `None` while waiting.
    pub(crate) fn take(&mut self) -> Option<Result<Option<(Msg, u64)>>> {
        if self.end.is_none()
            && let Some(item) = self.pending.remove(&self.next)
        {
            self.next += 1;
            match item {
                Item::Msg(msg, cost) => return Some(Ok(Some((msg, cost)))),
                Item::End(end) => self.end = Some(end),
            }
        }
        match (&self.end, &self.lost) {
            (Some(End::Closed), _) => Some(Ok(None)),
            (Some(End::Failed(reason)), _) => Some(Err(Error::Failed(reason.clone()))),
            (None, Some(reason)) => Some(Err(Error::Transient(reason.clone()))),
            (None, None) => None,
        }
    }
}

/// The receiving half of a carrier, owned by its reader tasks. Once the link's last handle is
/// gone, it has no stream to deliver to.
#[derive(Clone)]
pub(crate) struct Inlet {
    core: Weak<Core>,
    ctl: mpsc::UnboundedSender<Frame>,
    accepts: mpsc::Sender<Stream>,
}

impl Inlet {
    pub(crate) fn ctl(&self) -> &mpsc::UnboundedSender<Frame> {
        &self.ctl
    }

    pub(crate) async fn deliver(&self, event: Event) {
        let Some(core) = self.core.upgrade() else {
            return;
        };
        let (stream, seq, item) = match event {
            Event::Frame(Frame::Open { stream, name }) => {
                // A stream nobody accepts is dropped, which fails the peer's side.
                let _ = self.accepts.send(Stream::new(core, stream, name)).await;
                return;
            }
            Event::Frame(Frame::Credit { stream, bytes }) => {
                core.credit.add_permits(bytes as usize);
                if let Some(half) = core.halves.lock().unwrap().get(&stream) {
                    half.credit.add_permits(bytes as usize);
                }
                return;
            }
            Event::Msg(stream, seq, msg, cost) => (stream, seq, Item::Msg(msg, cost)),
            Event::Frame(Frame::Close { stream, seq }) => (stream, seq, Item::End(End::Closed)),
            Event::Frame(Frame::Fail { stream, seq, reason }) => {
                (stream, seq, Item::End(End::Failed(reason)))
            }
            Event::Frame(Frame::Data { .. } | Frame::Release { .. }) => {
                unreachable!("carriers deliver data as Event::Msg and free released refs")
            }
        };
        let halves = core.halves.lock().unwrap();
        match (halves.get(&stream), item) {
            (Some(half), item) => {
                half.inbox.lock().unwrap().put(seq, item);
                half.ready.notify_waiters();
            }
            (None, Item::Msg(_, cost)) => core.grant(stream, cost),
            (None, Item::End(_)) => {}
        }
    }

    /// The carrier is gone: every stream's reader fails with `reason` after its received data.
    pub(crate) fn lost(&self, reason: &str) {
        let Some(core) = self.core.upgrade() else {
            return;
        };
        core.credit.close();
        for half in core.halves.lock().unwrap().values() {
            half.credit.close();
            half.stop.notify_waiters();
            half.inbox.lock().unwrap().lost = Some(reason.to_owned());
            half.ready.notify_waiters();
        }
    }
}

impl Core {
    /// A link's core, and the inlet its carrier delivers into, which hands opened streams to
    /// `accepts`.
    pub(crate) fn new(
        out: Out,
        side: u64,
        faults: Faults,
        accepts: mpsc::Sender<Stream>,
    ) -> (Arc<Core>, Inlet) {
        let (ctl, ctl_rx) = mpsc::unbounded_channel();
        let (opened, halves) = (AtomicU64::new(0), Mutex::default());
        let credit = Semaphore::new(LINK_CREDIT as usize);
        let ctl_in = ctl.clone();
        let core = Arc::new(Core { out, side, opened, halves, credit, ctl, faults });
        tokio::spawn(control(Arc::downgrade(&core), ctl_rx));
        let inlet = Inlet { core: Arc::downgrade(&core), ctl: ctl_in, accepts };
        (core, inlet)
    }

    pub(crate) fn grant(&self, stream: u64, cost: u64) {
        let bytes = permits(cost).into();
        let _ = self.ctl.send(Frame::Credit { stream, bytes });
    }
}

/// Sends the control queue while the link's sending half exists.
async fn control(core: Weak<Core>, mut ctl: mpsc::UnboundedReceiver<Frame>) {
    while let Some(frame) = ctl.recv().await {
        let Some(core) = core.upgrade() else { return };
        if core.out.frame(frame).await.is_err() {
            return;
        }
    }
}

/// One end of a stream: sends to and receives from the other.
pub struct Stream {
    id: u64,
    name: String,
    half: Arc<Half>,
    core: Arc<Core>,
}

impl Stream {
    pub(crate) async fn open(core: &Arc<Core>, name: &str) -> Result<Stream> {
        let id = (core.opened.fetch_add(1, Relaxed) + 1) * 2 + core.side;
        let stream = Stream::new(core.clone(), id, name.to_owned());
        let name = name.to_owned();
        core.out.frame(Frame::Open { stream: id, name }).await?;
        Ok(stream)
    }

    fn new(core: Arc<Core>, id: u64, name: String) -> Stream {
        let half = Arc::new(Half {
            credit: Semaphore::new(credit_of(&name) as usize),
            tx: tokio::sync::Mutex::new(Tx::Open(0)),
            inbox: Mutex::default(),
            ready: Notify::new(),
            stop: Notify::new(),
        });
        core.halves.lock().unwrap().insert(id, half.clone());
        Stream { id, name, half, core }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The bytes this stream can send now without waiting.
    pub fn credit(&self) -> u64 {
        let link = self.core.credit.available_permits();
        self.half.credit.available_permits().min(link) as u64
    }

    pub async fn send(&self, msg: Msg) -> Result<()> {
        let mut tx = self.half.tx.lock().await;
        let Tx::Open(seq) = *tx else {
            return Err(Error::Invalid(format!("stream {} is closed", self.name)));
        };
        if matches!(self.core.out, Out::Mem(_)) {
            self.core.faults.count(&msg);
        }
        let (stop, gone) = (self.half.stop.notified(), || lost("the peer is gone"));
        if self.half.credit.is_closed() {
            return Err(gone()); // failed while this send waited its turn
        }
        let ready = async {
            if let Err(e) = self.core.faults.gate(&self.name).await {
                return Ok(Err(e));
            }
            let packed = self.core.out.pack(msg)?;
            let n = permits(packed.cost().min(credit_of(&self.name)));
            self.half.credit.acquire_many(n).await.map_err(|_| gone())?.forget();
            self.core.credit.acquire_many(n).await.map_err(|_| gone())?.forget();
            Ok::<_, Error>(Ok(packed))
        };
        let packed = tokio::select! {
            packed = ready => packed?,
            () = stop => return Err(gone()),
        };
        if let Err(e) = &packed {
            self.end(&mut tx, End::Failed(e.to_string())).await; // a cut fails the peer's reader too
        }
        self.core.out.data(self.id, seq, packed?).await?;
        *tx = Tx::Open(seq + 1);
        Ok(())
    }

    /// The next message and its credit, which its sender gets back once `Owed` drops.
    pub async fn recv_owed(&self) -> Result<Option<(Msg, Owed)>> {
        loop {
            let ready = self.half.ready.notified();
            let taken = {
                let mut inbox = self.half.inbox.lock().unwrap();
                self.grant_bytes(inbox.releases());
                inbox.take()
            };
            match taken {
                Some(Ok(Some((msg, cost)))) => {
                    let cost = cost.min(credit_of(&self.name)); // what its sender took
                    return Ok(Some((msg, Owed(self.core.clone(), self.id, cost))));
                }
                Some(end) => return end.map(|_| None),
                None => ready.await,
            }
        }
    }

    /// Counts device ref `id` as held until the reader releases it or the stream ends.
    pub fn hold_device(&self, id: u64) {
        self.half.inbox.lock().unwrap().held.insert(id);
    }

    /// The device refs released since the last call: by the reader's `Release`, or all of them
    /// once the peer's side ends. Waits while refs are held and none was released.
    pub async fn released(&self) -> Vec<u64> {
        loop {
            let ready = self.half.ready.notified();
            {
                let mut inbox = self.half.inbox.lock().unwrap();
                self.grant_bytes(inbox.releases());
                if inbox.ended() || !inbox.released.is_empty() || inbox.held.is_empty() {
                    return std::mem::take(&mut inbox.released);
                }
            }
            ready.await;
        }
    }

    fn grant_bytes(&self, bytes: u64) {
        if bytes > 0 {
            let _ = self.core.ctl.send(Frame::Credit { stream: self.id, bytes });
        }
    }

    pub async fn close(&self) {
        self.end(&mut *self.half.tx.lock().await, End::Closed).await;
    }

    /// Fails this side: a send still waiting for credit or on a hold fails at once.
    pub async fn fail(&self, reason: &str) {
        self.half.credit.close();
        self.half.stop.notify_waiters();
        let end = End::Failed(reason.to_owned());
        self.end(&mut *self.half.tx.lock().await, end).await;
    }

    /// Ends this direction, once; a link already gone has no one to tell.
    async fn end(&self, tx: &mut Tx, end: End) {
        if let Tx::Open(seq) = *tx {
            *tx = Tx::Ended;
            let _ = self.core.out.frame(end.frame(self.id, seq)).await;
        }
    }
}

impl End {
    fn frame(self, stream: u64, seq: u64) -> Frame {
        match self {
            End::Closed => Frame::Close { stream, seq },
            End::Failed(reason) => Frame::Fail { stream, seq, reason },
        }
    }
}

impl Drop for Stream {
    /// Fails the peer's reader if this side never ended, and grants back what it never read.
    fn drop(&mut self) {
        let core = &self.core;
        core.halves.lock().unwrap().remove(&self.id);
        if let Ok(Tx::Open(seq)) = self.half.tx.try_lock().as_deref() {
            let end = End::Failed("stream dropped".into());
            let _ = core.ctl.send(end.frame(self.id, *seq));
        }
        for item in std::mem::take(&mut self.half.inbox.lock().unwrap().pending).into_values() {
            if let Item::Msg(_, cost) = item {
                core.grant(self.id, cost);
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/stream.rs"]
mod tests;
