//! The worker's side of a joined actor log. Call bytes travel directly
//! between the worker and storage, the owner advances the durable prefix.
use super::{ActorCall, ActorJournal, batch};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result, invalid};
use tl_pack::{PART_BYTES, ReadGrant, WriteGrant};
use tl_run::ArtifactId;
use tokio::sync::{mpsc, oneshot};

#[derive(Serialize, Deserialize)]
pub struct ActorSession {
    pub next: u64,
    pub state: Option<Hash>,
}

#[derive(Serialize, Deserialize)]
pub enum LogMessage {
    Read(u64),
    Reserve {
        start: u64,
        count: u64,
        initial: Hash,
        state: Hash,
        id: ArtifactId,
        len: u64,
        checksum: [u8; 32],
    },
    Ack(Vec<String>),
}

#[derive(Serialize, Deserialize)]
pub enum LogReply {
    Input { start: u64, count: u64, id: ArtifactId, grant: Box<ReadGrant> },
    Write(Vec<WriteGrant>),
    Done,
}

type Request = (LogMessage, oneshot::Sender<LogReply>);
struct Remote {
    tip: ActorSession,
    requests: mpsc::Sender<Request>,
    replay: Option<(u64, u64, Bytes)>,
}

impl ActorSession {
    pub fn connect(self, requests: mpsc::Sender<Request>) -> impl ActorJournal {
        Remote { tip: self, requests, replay: None }
    }
}

impl Remote {
    async fn request(&self, message: LogMessage) -> Result<LogReply> {
        let (tx, rx) = oneshot::channel();
        self.requests.send((message, tx)).await.map_err(|_| Error::PlanStale)?;
        rx.await.map_err(|_| Error::PlanStale)
    }
    async fn read(&mut self, seq: u64) -> Result<(&[u8], u8, &[u8], &[u8])> {
        if self.replay.as_ref().is_none_or(|(start, count, _)| seq < *start || seq - *start >= *count) {
            self.replay = None;
            let LogReply::Input { start, count, id, grant } = self.request(LogMessage::Read(seq)).await?
            else {
                return Err(Error::PlanStale);
            };
            if grant.bytes() > batch::ACTOR_BATCH_BYTES as u64 {
                return Err(Error::PlanStale);
            }
            let bytes = if grant.bytes() <= PART_BYTES {
                grant.download().await?
            } else {
                let mut data = Vec::with_capacity(grant.bytes() as usize);
                for i in 0..grant.bytes().div_ceil(PART_BYTES) as usize {
                    data.extend_from_slice(&grant.part(i).await?);
                }
                if blake3::hash(&data).to_hex().as_str() != grant.checksum() {
                    return Err(Error::PlanStale);
                }
                data.into()
            };
            if seq < start || seq - start >= count || batch::actor_batch_id(&bytes) != id {
                return Err(Error::PlanStale);
            }
            self.replay = Some((start, count, bytes));
        }
        let (start, count, data) = self.replay.as_ref().ok_or(Error::PlanStale)?;
        batch::find_actor_call(data, *count, seq - *start)
    }
}

impl ActorJournal for Remote {
    fn next(&self) -> u64 {
        self.tip.next
    }
    fn end_replay(&mut self) {
        self.replay = None;
    }
    async fn resume(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(seq) = self.next().checked_sub(1) else { return Ok(None) };
        let expected = self.tip.state.clone();
        let (_, _, _, state) = self.read(seq).await?;
        if expected != Some(batch::actor_state_hash(state)) {
            return Err(Error::PlanStale);
        }
        Ok(Some(state.to_vec()))
    }
    async fn lookup(&mut self, seq: u64, request: &[u8]) -> Result<Option<(u8, Vec<u8>)>> {
        if seq >= self.next() {
            return Ok(None);
        }
        let (original, tag, reply, _) = self.read(seq).await?;
        if original != request {
            return Err(invalid("different request for sealed actor call"));
        }
        Ok(Some((tag, reply.to_vec())))
    }
    async fn seal(&mut self, start: u64, initial: &[u8], calls: &[ActorCall]) -> Result<()> {
        self.end_replay();
        let bytes = batch::encode_actor_batch(initial, calls)?;
        let state = batch::actor_state_hash(&calls.last().ok_or(Error::PlanStale)?.state);
        let count = calls.len() as u64;
        let message = LogMessage::Reserve {
            start,
            count,
            state: state.clone(),
            initial: batch::actor_state_hash(initial),
            id: batch::actor_batch_id(&bytes),
            len: bytes.len() as u64,
            checksum: *blake3::hash(&bytes).as_bytes(),
        };
        let LogReply::Write(grant) = self.request(message).await? else { return Err(Error::PlanStale) };
        let etag = WriteGrant::upload_edit(grant, bytes).await?.into_iter().map(|(tag, _)| tag).collect();
        let LogReply::Done = self.request(LogMessage::Ack(etag)).await? else { return Err(Error::PlanStale) };
        self.tip =
            ActorSession { next: start.checked_add(count).ok_or(Error::PlanStale)?, state: Some(state) };
        Ok(())
    }
}
