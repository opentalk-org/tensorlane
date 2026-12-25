//! A Linux subprocess bound to a single captured assignment.
mod actor;
mod archive;
mod blob;
pub(crate) use blob::open as open_beneath;
pub(crate) mod gpu;
pub(crate) mod limits;
pub(crate) mod logs;
mod mount;
mod replicas;
mod secret;
mod service;
pub use secret::with_secrets;
pub(crate) use service::serve as serve_actor;
pub use service::start_actor;
pub(crate) mod ipc;
mod output;
pub(crate) mod stage;
mod wire;

use std::{path::PathBuf, sync::Arc};
use tl_core::{Map, Result, invalid, runtime};
use tl_exec::{CheckedOutput, Invocation, Output, WorkerCall};
use tl_graph::{OpKind, Runtime};
use tl_job::{Execution, JobAssignment, JobTask};
use tl_repo::GitVfs;
use tl_run::{ArtifactId, Preview};
use tl_work::{BucketKey, CheckpointRef};
use tokio::sync::{Semaphore, watch};

/// A session borrows its exact execution. The caller supplies a dedicated
/// installed environment for Python and a cancellation signal for this lease.
pub struct ProcessWorker<'job> {
    work: &'job Execution,
    lease: &'job tl_job::Lease,
    binary: Option<&'job ArtifactId>,
    op: &'job tl_graph::OpNode,
    source: Option<Arc<GitVfs>>,
    stage: Option<Arc<stage::Stage>>,
    python: Option<PathBuf>,
    scratch: PathBuf,
    cancelled: watch::Receiver<bool>,
    disk: u64,
    limit: usize,
    credit: Arc<Semaphore>,
    control: wire::Control,
    pub(crate) blobs: Option<tl_pack::WorkerBlobs<'job>>,
    compute_ns: Option<u64>,
    joined: bool,
    previous: Option<Vec<u8>>,
    checkpoints: secret::Checkpoints,
    session: Option<wire::Session>,
    retired: bool,
}

fn revoked(cancelled: &watch::Receiver<bool>) -> bool {
    cancelled.has_changed().is_err() || *cancelled.borrow()
}

impl<'job> ProcessWorker<'job> {
    pub fn assigned(
        job: &'job JobAssignment,
        source: impl Into<Arc<GitVfs>>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
    ) -> Result<Self> {
        Self::joined(job, source.into(), python, scratch, cancelled, None)
    }

    pub(crate) fn joined(
        job: &'job JobAssignment,
        source: Arc<GitVfs>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
        previous: Option<Vec<u8>>,
    ) -> Result<Self> {
        job.validate()?;
        let mut worker = Self::open(job, source, python, scratch, cancelled)?;
        worker.joined = true;
        worker.keep_session();
        if worker.op.actor_parent().is_some() != previous.is_some() {
            return Err(invalid("actor continuation requires a scoped checkpoint"));
        }
        if let Some(state) = previous {
            worker.restore(state)?;
        }
        Ok(worker)
    }

    fn restore(&mut self, state: Vec<u8>) -> Result<()> {
        self.limit = self
            .limit
            .checked_sub(state.len())
            .ok_or_else(|| invalid("actor state exceeds worker capacity"))?;
        let actor = self.op.actors.first().ok_or(tl_core::Error::PlanStale)?;
        self.previous = Some(self.checkpoints.open(actor, state)?);
        Ok(())
    }
    async fn finish(&mut self) -> Result<Map<tl_graph::ActorId, Vec<u8>>> {
        let session = self.take_active()?.ok_or(tl_core::Error::PlanStale)?;
        tokio::select! {
            biased;
            _=self.cancelled.wait_for(|cancelled|*cancelled)=>Err(runtime("worker lease revoked")),
            result=session.finish()=>result,
        }
    }
    fn open(
        job: &'job JobAssignment,
        source: Arc<GitVfs>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
    ) -> Result<Self> {
        if revoked(&cancelled) || source.preview() != Preview::Commit(job.git_sha.clone()) {
            return Err(invalid("inactive worker lease or incorrect source revision"));
        }
        let JobTask::Execute(work) = &job.task else {
            return Err(invalid("expected assigned computation"));
        };
        let op = &work.operation;
        let OpKind::Compute { runtime: language, call, .. } = &op.kind else {
            return Err(invalid("expected a worker computation"));
        };
        if op.outputs.is_empty() {
            return Err(invalid("expected worker outputs"));
        }
        let binary = match language {
            Runtime::Rust => {
                Some(work.binaries.get(&call.file).ok_or_else(|| invalid("missing Rust executable"))?)
            }
            Runtime::Python if python.is_some() => None,
            Runtime::Python => return Err(runtime("missing Python worker environment")),
        };
        let resources = &job.resources;
        if resources.cpu_millis == 0 || resources.disk_bytes == 0 || resources.ram_bytes == 0 {
            return Err(invalid("missing worker capacity"));
        }
        let bytes = resources.ram_bytes.min(Semaphore::MAX_PERMITS as u64) as usize;
        let (control, limit) = wire::control(op, bytes)?;
        Ok(Self {
            work,
            lease: &job.lease,
            binary,
            op,
            source: Some(source),
            stage: None,
            python,
            scratch,
            cancelled,
            disk: resources.disk_bytes,
            limit,
            credit: Arc::new(Semaphore::new(limit)),
            control,
            blobs: None,
            compute_ns: None,
            joined: false,
            previous: None,
            checkpoints: secret::Checkpoints::new(op)?,
            session: None,
            retired: false,
        })
    }

    // Keep ownership in the pending future. Cancellation and a dropped
    // future both retire the session and drop its entire process group.
    fn take_active(&mut self) -> Result<Option<wire::Session>> {
        let session = self.session.take();
        if self.cancelled() {
            return Err(runtime("inactive worker lease"));
        }
        self.retired = true;
        Ok(session)
    }

    async fn prepare(&mut self) -> Result<()> {
        if let Some(source) = self.source.take() {
            let (python, scratch, disk, signal) =
                (self.python.clone(), self.scratch.clone(), self.disk, self.cancelled.clone());
            let binary = self.binary.cloned();
            self.stage = Some(Arc::new(
                tokio::task::spawn_blocking(move || {
                    stage::Stage::prepare(source, python, binary, scratch, disk, signal)
                })
                .await
                .map_err(runtime)??,
            ));
        }
        Ok(())
    }

    async fn dispatch(
        &mut self,
        mut input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
        session: Option<wire::Session>,
    ) -> Result<Option<wire::Session>> {
        let op = self.op;
        if !input.bound_to(op, output) {
            return Err(invalid("worker invocation differs from its lease"));
        }
        let rank =
            matches!(input.call().scope, tl_graph::InvocationScope::Ranks { .. }) && output.scopes() == 1;
        let cursors = input.take_cursors();
        let spent = input.spent();
        let mut batch = ipc::project(input, &cursors)?;
        self.compute_ns = None;
        if self
            .work
            .stage
            .value_policy
            .is_some_and(|p| p.probe == tl_work::ValueMode::Auto || p.fill == tl_work::ValueMode::Auto)
        {
            batch.schema_metadata_mut().insert("tl.sample".into(), "1".into());
        }
        if rank {
            batch.schema_metadata_mut().insert("tl.single_rank".into(), "1".into());
        }
        let writable = op.outputs.values().flatten().any(|f| f.ty.contains_blob());
        self.prepare().await?;
        let mut blobs = self.blobs.as_mut();
        if let Some(io) = blobs.as_mut() {
            io.reset();
            if io.input(&batch)? || writable || cursors.slots().len() > 0 {
                batch.schema_metadata_mut().insert("tl.blobs".into(), "1".into());
            } else {
                blobs = None;
            }
        }
        let retry = op.hints.get("retries").is_some_and(|n| n != "1");
        // Only a function's consumed positions can become a checkpoint.
        let python = matches!(&op.kind, OpKind::Compute { runtime: Runtime::Python, .. });
        let replay = if op.secret_names().is_empty()
            && (retry || python && op.actors.is_empty() && output.consumed().is_some())
        {
            wire::Replay::new(&cursors, &mut batch, retry, op.outputs.contains_key("0"))
        } else {
            wire::Replay::default()
        };
        if output.missing().is_some() {
            batch.schema_metadata_mut().insert("tl.retain".into(), "1".into());
        }
        if output.completion_order() {
            batch.schema_metadata_mut().insert("tl.ready".into(), "1".into());
        }
        let limit = self.limit;
        let frame =
            tokio::task::spawn_blocking(move || ipc::encode(&batch, limit)).await.map_err(runtime)??;
        if frame.size() >= limit as u64 {
            return Err(runtime("no capacity for worker output"));
        }
        let _hold = self.credit.clone().acquire_many_owned(frame.size() as u32).await.map_err(runtime)?;
        let turn = wire::Turn {
            compute_ns: &mut self.compute_ns,
            retryable: false,
            timed_out: None,
            spent,
            replay,
            blobs,
            writable,
            control: &self.control,
            op,
            previous: self.previous.take(),
            limit: limit - frame.size() as usize,
            input: frame,
            cursors,
            credit: &self.credit,
        };
        let task = tl_exec::Task { operation: op, ..crate::task(self.work, self.lease) };
        turn.run(self.stage.as_ref().unwrap(), session, output, task).await
    }
}

impl WorkerCall for ProcessWorker<'_> {
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        self.compute_ns.take().map(|ns| (ns, self.joined))
    }
    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let session = self.take_active()?;
        let previous = output.missing().map_or(0, |m| m.len());
        let mut signal = self.cancelled.clone();
        let result = tokio::select! {
            biased;
            _=signal.wait_for(|cancelled|*cancelled)=>Err(runtime("worker lease revoked")),
            result=self.dispatch(input,output,session)=>result,
        };
        if revoked(&self.cancelled) {
            return Err(runtime("worker lease revoked"));
        }
        // A call that failed before any output leaves the sink intact. The
        // next rows of a map still run, each in a fresh interpreter.
        if let Err(tl_core::Error::Call(_)) = &result
            && self.op.actors.is_empty()
        {
            self.retired = false;
        }
        self.session = result?;
        self.retired = false;
        if let Some((_, detail)) = output.missing().and_then(|m| m.get(previous)) {
            return Err(tl_core::Error::Call(detail.clone()));
        }
        Ok(())
    }

    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        let actor = self.op.actors.first();
        let journals = if self.session.is_none() {
            self.take_active()?;
            let Some(actor) = actor else { return Ok(None) };
            Map::from([(actor.clone(), self.previous.take().unwrap_or_default())])
        } else {
            self.finish().await?
        };
        let mut journals = self.checkpoints.seal(journals)?;
        actor.map(|id| journals.remove(id).ok_or(tl_core::Error::PlanStale)).transpose()
    }

    fn cancelled(&self) -> bool {
        self.retired || revoked(&self.cancelled)
    }

    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        &self.work.stage.checkpoints
    }
}

#[cfg(test)]
mod tests;
