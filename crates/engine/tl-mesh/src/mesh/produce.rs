//! One attempt to produce this peer's part of a shuffle.
use std::sync::Arc;

use tl_core::{Result, runtime};

use super::Node;
use crate::payload::SpoolFrame;
use crate::spool::PartitionSpool;

/// Pushes the payloads of one attempt. Dropping it before `finish` fails the attempt, so that consumers do
/// not wait for the rest until the run ends.
pub struct ShuffleProducer {
    node: Arc<Node>,
    run_id: String,
    stage: String,
    spool: PartitionSpool,
    generation: u64,
    finished: bool,
}

impl ShuffleProducer {
    pub(super) fn start(node: Arc<Node>, run_id: &str, stage: &str, attempt: u32) -> Result<Self> {
        let (spool, generation) = node.shuffles.begin(run_id, stage, attempt)?;
        let (run_id, stage) = (run_id.to_owned(), stage.to_owned());
        Ok(Self { node, run_id, stage, spool, generation, finished: false })
    }

    /// Append `frame`, whose numbers count from 0 in each partition and attempt.
    pub async fn push(&self, partition: u32, frame: SpoolFrame) -> Result<()> {
        self.spool.push(partition, frame).await
    }

    /// Every partition got its last payload.
    pub fn finish(mut self) {
        self.finished = true;
    }
}

impl Drop for ShuffleProducer {
    fn drop(&mut self) {
        if !self.finished {
            let error = runtime(format!("the producer of stage {:?} did not finish", self.stage));
            self.node.shuffles.abandon(&self.run_id, &self.stage, self.generation, error);
        }
    }
}
