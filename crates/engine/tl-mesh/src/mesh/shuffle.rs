//! The producer side of a shuffle, and which shuffles this node knows.
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, MutexGuard, PoisonError};

use tl_core::{Error, Result, invalid, runtime};
use tl_types::{PeerId, StageId};
use tokio::sync::Notify;

use super::Node;
use super::protocol::Reply;
use crate::StreamFrame;
use crate::credit::{Credit, until};
use crate::payload::SpoolFrame;
use crate::spool::{Overflow, PartitionSpool, SpoolConfig, SpoolCursor};
use crate::wire::{Broken, Reader, SendStream, Sender, Wire, refuse, send_control};

const MAX_CLOSED: usize = 1024;

/// Shape of one stage's output, which its producers and consumers agree on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShuffleSpec {
    pub partitions: u32,
    /// Consumers that each read everything.
    pub consumers: u32,
    /// Peers that push. A partition is delivered in this order of producers. Empty means this peer alone.
    pub producers: Vec<PeerId>,
}

struct Shuffle {
    spec: ShuffleSpec,
    /// Only on a producer.
    output: Option<Output>,
    readers: HashMap<(u32, u32), Holder>,
}

/// What the current attempt of this producer has pushed, or an empty spool that waits for the next one.
struct Output {
    spool: PartitionSpool,
    /// Counts the spools of this stage.
    generation: u64,
    /// The latest attempt that began.
    attempt: Option<u32>,
    /// Whether an attempt pushes into `spool` or has filled it.
    taken: bool,
}

/// The peer that reads as a consumer of a partition.
struct Holder {
    peer: PeerId,
    /// The spool that its payloads came from.
    generation: u64,
}

/// When a peer may read as a consumer that another one holds.
pub(super) enum Claim<'a> {
    IfFree,
    From(&'a str),
    /// For this node itself, which only its own run can ask to read.
    Always,
}

pub(super) struct Shuffles {
    ram: Credit,
    overflow: Overflow,
    open: Mutex<HashMap<String, HashMap<StageId, Shuffle>>>,
    /// Runs that ended lately. A late consumer must not wait for their stages.
    closed: Mutex<VecDeque<String>>,
    declared: Notify,
}

/// Where a consumer is in a stage.
#[derive(Clone)]
pub(super) struct Position {
    pub stage: StageId,
    pub partition: u32,
    pub consumer: u32,
    pub from: u64,
}

impl Shuffles {
    pub fn new(ram: Credit, overflow: Overflow) -> Self {
        Self { ram, overflow, open: Mutex::default(), closed: Mutex::default(), declared: Notify::new() }
    }

    fn open(&self) -> MutexGuard<'_, HashMap<String, HashMap<StageId, Shuffle>>> {
        self.open.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn declare(&self, own: &str, run_id: &str, stage: &str, mut spec: ShuffleSpec) -> Result<()> {
        if spec.producers.is_empty() {
            spec.producers.push(own.to_owned());
        }
        let mut distinct = HashSet::new();
        if let Some(twice) = spec.producers.iter().find(|peer| !distinct.insert(*peer)) {
            return Err(invalid(format!("stage {stage:?} lists producer {twice:?} twice")));
        }
        let mut open = self.open();
        let run = open.entry(run_id.to_owned()).or_default();
        if let Some(known) = run.get(stage) {
            let same = known.spec == spec;
            return if same { Ok(()) } else { Err(invalid(format!("stage {stage:?} has another shape"))) };
        }
        let produces = spec.producers.iter().any(|peer| peer == own);
        let spool = produces.then(|| self.empty(&spec)).transpose()?;
        let output = spool.map(|spool| Output { spool, generation: 0, attempt: None, taken: false });
        run.insert(stage.to_owned(), Shuffle { spec, output, readers: HashMap::new() });
        self.closed().retain(|closed| closed != run_id);
        self.declared.notify_waiters();
        Ok(())
    }

    fn empty(&self, spec: &ShuffleSpec) -> Result<PartitionSpool> {
        PartitionSpool::new(SpoolConfig {
            partitions: spec.partitions,
            consumers: spec.consumers,
            ram: self.ram,
            overflow: self.overflow.clone(),
        })
    }

    /// Start `attempt` of this producer with an empty spool, and end the one before it.
    pub fn begin(&self, run_id: &str, stage: &str, attempt: u32) -> Result<(PartitionSpool, u64)> {
        let mut open = self.open();
        let shuffle = open.get_mut(run_id).and_then(|run| run.get_mut(stage));
        let Shuffle { spec, output, .. } = shuffle.ok_or_else(|| undeclared(stage))?;
        let output = output.as_mut().ok_or_else(|| undeclared(stage))?;
        if output.attempt.is_some_and(|latest| attempt < latest) {
            return Err(runtime(format!("a later attempt already produces stage {stage:?}")));
        }
        if output.taken {
            let replaced = std::mem::replace(&mut output.spool, self.empty(spec)?);
            output.generation += 1;
            replaced.fail(runtime(format!("a later attempt replaced this producer of stage {stage:?}")));
        }
        (output.attempt, output.taken) = (Some(attempt), true);
        Ok((output.spool.clone(), output.generation))
    }

    /// The attempt that began with `generation` failed. Later consumers wait for the next one.
    pub fn abandon(&self, run_id: &str, stage: &str, generation: u64, error: Error) {
        let mut open = self.open();
        let Some(Shuffle { spec, output: Some(output), .. }) =
            open.get_mut(run_id).and_then(|run| run.get_mut(stage))
        else {
            return;
        };
        if output.generation != generation {
            return;
        }
        output.spool.fail(error);
        // The same shape made a spool before.
        if let Ok(empty) = self.empty(spec) {
            output.spool = empty;
            output.generation += 1;
            output.taken = false;
        }
    }

    fn closed(&self) -> MutexGuard<'_, VecDeque<String>> {
        self.closed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this peer produces a stage, an error if it never will, or `None` if the stage is not declared
    /// yet.
    fn find(&self, run_id: &str, stage: &str) -> Option<Result<()>> {
        if let Some(shuffle) = self.open().get(run_id).and_then(|run| run.get(stage)) {
            return Some(shuffle.output.as_ref().map(drop).ok_or_else(|| undeclared(stage)));
        }
        let ended = self.closed().iter().any(|closed| closed == run_id);
        ended.then(|| Err(runtime("the run ended")))
    }

    /// Let `peer` read as the consumer in `position`, or return the peer that does.
    pub fn claim(
        &self,
        run_id: &str,
        position: &Position,
        peer: &str,
        claim: Claim,
    ) -> Result<Option<PeerId>> {
        let Position { stage, partition, consumer, .. } = position;
        let mut open = self.open();
        let shuffle =
            open.get_mut(run_id).and_then(|run| run.get_mut(stage)).ok_or_else(|| undeclared(stage))?;
        if *partition >= shuffle.spec.partitions || *consumer >= shuffle.spec.consumers {
            return Err(invalid(format!(
                "stage {stage:?} has no partition {partition} for consumer {consumer}"
            )));
        }
        let generation = shuffle.output.as_ref().map_or(0, |output| output.generation);
        let new = || Holder { peer: peer.to_owned(), generation };
        let holder = shuffle.readers.entry((*partition, *consumer)).or_insert_with(new);
        let free = match claim {
            Claim::IfFree => false,
            Claim::From(gone) => holder.peer == gone,
            Claim::Always => true,
        };
        if !free && holder.peer != peer {
            return Ok(Some(holder.peer.clone()));
        }
        peer.clone_into(&mut holder.peer);
        Ok(None)
    }

    /// The spool that a consumer goes on with after its claim. What it read before `position` must come from
    /// there too.
    pub fn resume(&self, run_id: &str, position: &Position) -> Result<PartitionSpool> {
        let Position { stage, partition, consumer, from } = position;
        let mut open = self.open();
        let shuffle = open.get_mut(run_id).and_then(|run| run.get_mut(stage));
        let Shuffle { output, readers, .. } = shuffle.ok_or_else(|| undeclared(stage))?;
        let output = output.as_ref().ok_or_else(|| undeclared(stage))?;
        let holder = readers.get_mut(&(*partition, *consumer)).ok_or(Error::PlanStale)?;
        if *from > 0 && holder.generation != output.generation {
            return Err(runtime(format!("the producer of stage {stage:?} started over")));
        }
        holder.generation = output.generation;
        Ok(output.spool.clone())
    }

    /// `peer` wants no more of a partition. A stage that is not here keeps nothing for it.
    pub fn leave(&self, peer: &str, run_id: &str, position: &Position) -> Result<()> {
        let Some(spool) = self.spool(run_id, &position.stage) else { return Ok(()) };
        if self.claim(run_id, position, peer, Claim::IfFree)?.is_some() {
            return Err(Error::PermissionDenied("another peer reads as this consumer".into()));
        }
        spool.leave(position.partition, position.consumer)
    }

    fn spool(&self, run_id: &str, stage: &str) -> Option<PartitionSpool> {
        Some(self.open().get(run_id)?.get(stage)?.output.as_ref()?.spool.clone())
    }

    pub fn producers(&self, run_id: &str, stage: &str) -> Result<Vec<PeerId>> {
        let open = self.open();
        let shuffle = open.get(run_id).and_then(|run| run.get(stage));
        Ok(shuffle.ok_or_else(|| undeclared(stage))?.spec.producers.clone())
    }

    pub async fn push(&self, run_id: &str, frame: StreamFrame) -> Result<()> {
        let StreamFrame { stage, partition, seq, payload, end_of_stream: last, .. } = frame;
        let spool = self.spool(run_id, &stage).ok_or_else(|| undeclared(&stage))?;
        spool.push(partition, SpoolFrame { seq, payload, last }).await
    }

    pub fn close(&self, run_id: &str) {
        let run = self.open().remove(run_id).unwrap_or_default();
        {
            let mut closed = self.closed();
            closed.push_back(run_id.to_owned());
            if closed.len() > MAX_CLOSED {
                closed.pop_front();
            }
        }
        self.declared.notify_waiters();
        for output in run.into_values().filter_map(|shuffle| shuffle.output) {
            output.spool.fail(runtime("the run ended"));
        }
    }
}

fn undeclared(stage: &str) -> Error {
    Error::NotFound(format!("stage {stage:?} has no shuffle on this peer"))
}

impl Node {
    /// Answer a consumer. It may ask before this producer knows about the stage.
    pub(super) async fn send_partition(
        &self,
        peer: &str,
        run_id: &str,
        position: Position,
        window: Credit,
        mut out: SendStream,
        mut input: Reader,
    ) -> Wire<()> {
        let find = || self.shuffles.find(run_id, &position.stage);
        let found = match find() {
            Some(found) => found,
            None => {
                send_control(&mut out, &Ok::<_, Error>(Reply::Waiting)).await?;
                tokio::select! {
                    found = until(&self.shuffles.declared, find) => found,
                    // The consumer sends nothing before the first payload, so this is its end.
                    _ = input.any() => return Err(Broken::Cancelled),
                }
            }
        };
        let attach = async {
            found?;
            self.claim(peer, run_id, &position).await?;
            self.shuffles.resume(run_id, &position)?.cursor(
                position.partition,
                position.consumer,
                position.from,
            )
        };
        let mut cursor = match attach.await {
            Ok(cursor) => cursor,
            Err(error) => {
                refuse(&mut out, error).await;
                return Ok(());
            }
        };
        match stream(&mut cursor, position.from, window, out, input).await {
            // Keep everything unconfirmed for a consumer that connects again.
            Err(Broken::Lost(cause)) => Err(Broken::Lost(cause)),
            // It has everything, or wants no more. Nobody else reads in its place.
            ended => cursor.close().map_err(Broken::from).and(ended),
        }
    }

    /// Only one peer reads as a given consumer. Another one may take over if that peer is gone.
    async fn claim(&self, peer: &str, run_id: &str, position: &Position) -> Result<()> {
        let taken = || Error::PermissionDenied("another peer reads as this consumer".into());
        let Some(holder) = self.shuffles.claim(run_id, position, peer, Claim::IfFree)? else { return Ok(()) };
        if self.members.get(&holder).await.is_ok() {
            return Err(taken());
        }
        let left = self.shuffles.claim(run_id, position, peer, Claim::From(&holder))?;
        left.map_or(Ok(()), |_| Err(taken()))
    }
}

/// Send a partition from payload `from` on, until the consumer confirmed the last one.
async fn stream(
    cursor: &mut SpoolCursor,
    from: u64,
    window: Credit,
    mut out: SendStream,
    input: Reader,
) -> Wire<()> {
    send_control(&mut out, &Ok::<_, Error>(Reply::Done)).await?;
    let mut sender = Sender::new(out, input, window, from)?;
    match feed(cursor, &mut sender).await {
        Ok(end) => sender.finish(end).await,
        Err(Broken::Failed(error)) => sender.fail(error).await,
        Err(broken) => Err(broken),
    }
}

/// Send until the last payload. Returns the number after it.
async fn feed(cursor: &mut SpoolCursor, sender: &mut Sender) -> Wire<u64> {
    let mut end = 0;
    loop {
        tokio::select! {
            biased;
            returned = sender.returned() => returned?,
            frame = cursor.next() => {
                let Some(frame) = frame? else { return Ok(end) };
                sender.send(&frame).await?;
                end = frame.seq + 1;
                if frame.last {
                    return Ok(end);
                }
            }
        }
        cursor.ack(sender.confirmed())?;
    }
}
