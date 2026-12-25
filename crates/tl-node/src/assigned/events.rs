//! One lease-scoped event sequence. Cancellation interrupts a blocked sender.
use tl_core::{Result, runtime};
use tl_exec::{Progress, Report};
use tl_graph::PersistMode;
use tl_job::{JobEvent, JobUpdate, Lease};
use tl_run::ArtifactId;
use tl_work::{BucketKey, CheckpointRef, UnitReceipt};
use tokio::sync::{mpsc, watch};

pub(super) struct Events<'a> {
    lease: &'a Lease,
    sequence: u64,
    cancelled: watch::Receiver<bool>,
    events: mpsc::Sender<JobEvent>,
}

impl<'a> Events<'a> {
    pub(super) fn new(
        lease: &'a Lease,
        cancelled: watch::Receiver<bool>,
        events: mpsc::Sender<JobEvent>,
    ) -> Self {
        Self { lease, sequence: 0, cancelled, events }
    }
    async fn send(&mut self, update: JobUpdate) -> Result<()> {
        let slot = tokio::select! {
            biased;
            _ = self.cancelled.wait_for(|stop| *stop) => return Err(runtime("job cancelled")),
            slot=self.events.reserve()=>slot.map_err(|_|runtime("run stopped before receipt"))?,
        };
        let sequence = self.sequence;
        self.sequence = sequence.checked_add(1).ok_or_else(|| runtime("job event sequence exhausted"))?;
        slot.send(JobEvent { lease: self.lease.clone(), sequence, update });
        Ok(())
    }
    pub(super) async fn finish(mut self, report: Report) -> Result<()> {
        let Report { metrics, failed_rows, segments_root } = report;
        self.send(JobUpdate::Finished { metrics, failed_rows, segments_root }).await
    }
}

impl Progress for Events<'_> {
    async fn committed(&mut self, receipt: UnitReceipt) -> Result<()> {
        self.send(JobUpdate::Committed(receipt)).await
    }
    async fn skipped(&mut self, artifact: ArtifactId) -> Result<()> {
        self.send(JobUpdate::Skipped(artifact)).await
    }
    async fn persistence(&mut self, mode: PersistMode) -> Result<()> {
        self.send(JobUpdate::Persistence(mode)).await
    }
    async fn checkpoint(&mut self, bucket: BucketKey, checkpoint: CheckpointRef) -> Result<()> {
        self.send(JobUpdate::Checkpoint { bucket, checkpoint }).await
    }
}
