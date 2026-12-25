//! The worker's half of an actor. Calls are recorded as one ordered batch
//! before their replies are released. Checkpoints cover one assignment.
pub(crate) mod batch;
pub(crate) mod checkpoint;
pub(crate) mod session;
pub(crate) use checkpoint::{ActorAssignment, ActorReceipt};
use tl_core::Result;

pub struct ActorCall {
    pub request: Vec<u8>,
    pub tag: u8,
    pub reply: Vec<u8>,
    pub state: Vec<u8>,
}

pub trait ActorJournal: Send + Sync + 'static {
    fn next(&self) -> u64;
    fn end_replay(&mut self);
    fn resume(&mut self) -> impl Future<Output = Result<Option<Vec<u8>>>> + Send;
    fn seal(
        &mut self,
        start: u64,
        initial: &[u8],
        calls: &[ActorCall],
    ) -> impl Future<Output = Result<()>> + Send;
    fn lookup(
        &mut self,
        seq: u64,
        request: &[u8],
    ) -> impl Future<Output = Result<Option<(u8, Vec<u8>)>>> + Send;
}
