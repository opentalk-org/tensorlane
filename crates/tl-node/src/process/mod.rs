//! A Linux subprocess bound to a single captured assignment.
mod actor;
mod service;
pub use service::start_actor;
mod ipc;
mod output;
pub(crate) mod stage;
mod wire;

use std::path::PathBuf;
use std::sync::Arc;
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
    binary: Option<&'job ArtifactId>,
    op: &'job tl_graph::OpNode,
    source: Option<Arc<GitVfs>>,
    stage: Option<stage::Stage>,
    python: Option<PathBuf>,
    scratch: PathBuf,
    cancelled: watch::Receiver<bool>,
    disk: u64,
    limit: usize,
    credit: Arc<Semaphore>,
    control: Vec<u8>,
    previous: Option<Vec<u8>>,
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
        job.validate()?;
        let worker = Self::open(job, None, source.into(), python, scratch, cancelled)?;
        if worker.op.actor_parent().is_some() {
            return Err(invalid("actor continuation requires a scoped checkpoint"));
        }
        Ok(worker)
    }

    pub(crate) async fn leased(
        job: &'job JobAssignment,
        source: Arc<GitVfs>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
        access: &impl tl_store::AssignedStreams,
    ) -> Result<Self> {
        job.validate()?;
        let mut worker = Self::open(job, None, source, python, scratch, cancelled)?;
        if let Some(tl_job::JobInput::Actor { execution }) = worker.work.inputs.get(tl_graph::ACTOR_STATE) {
            let state = access.actor_state(&worker.op.actors[0], execution).await?;
            worker.limit = worker
                .limit
                .checked_sub(state.len())
                .ok_or_else(|| invalid("actor state exceeds worker capacity"))?;
            worker.previous = Some(state);
        }
        Ok(worker)
    }

    pub(crate) fn feedback(
        job: &'job JobAssignment,
        op: &'job tl_graph::OpNode,
        source: Arc<GitVfs>,
        cancelled: watch::Receiver<bool>,
    ) -> Result<Self> {
        let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
        Self::open(job, Some(op), source, python, std::env::temp_dir(), cancelled)
    }
    fn open(
        job: &'job JobAssignment,
        body: Option<&'job tl_graph::OpNode>,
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
        let op = match (&work.operation.kind, body) {
            (OpKind::Loop { body, .. }, Some(child))
                if body.nodes.get(&child.id).is_some_and(|expected| std::ptr::eq(child, expected)) =>
            {
                child
            }
            (_, None) => &work.operation,
            _ => return Err(invalid("worker outside the assigned loop body")),
        };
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
        let control = wire::control(op, bytes)?;
        let limit = bytes - control.len();
        Ok(Self {
            work,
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
            previous: None,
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

    async fn dispatch(
        &mut self,
        mut input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
        session: Option<wire::Session>,
    ) -> Result<Option<wire::Session>> {
        let op = self.op;
        if !input.bound_to(op, output) || input.actor() != op.actors.first() {
            return Err(invalid("worker invocation differs from its lease"));
        }
        let cursors = input.take_cursors();
        let batch = ipc::project(input, &cursors)?;
        let limit = self.limit;
        let frame =
            tokio::task::spawn_blocking(move || ipc::encode(&batch, limit)).await.map_err(runtime)??;
        if frame.size() >= self.limit as u64 {
            return Err(runtime("no capacity for worker output"));
        }
        if let Some(source) = self.source.take() {
            let (python, scratch, disk, signal) =
                (self.python.clone(), self.scratch.clone(), self.disk, self.cancelled.clone());
            let binary = self.binary.cloned();
            self.stage = Some(
                tokio::task::spawn_blocking(move || {
                    stage::Stage::prepare(source, python, binary, scratch, disk, signal)
                })
                .await
                .map_err(runtime)??,
            );
        }
        let _hold = self.credit.clone().acquire_many_owned(frame.size() as u32).await.map_err(runtime)?;
        let turn = wire::Turn {
            control: &self.control,
            previous: self.previous.take(),
            limit: limit - frame.size() as usize,
            input: frame,
            cursors,
            credit: &self.credit,
        };
        turn.run(self.stage.as_ref().unwrap(), session, !self.op.actors.is_empty(), output).await
    }
}

impl WorkerCall for ProcessWorker<'_> {
    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let session = self.take_active()?;
        let mut signal = self.cancelled.clone();
        let result = tokio::select! {
            biased;
            _=signal.wait_for(|cancelled|*cancelled)=>Err(runtime("worker lease revoked")),
            result=self.dispatch(input,output,session)=>result,
        };
        if revoked(&self.cancelled) {
            return Err(runtime("worker lease revoked"));
        }
        self.session = result?;
        self.retired = false;
        Ok(())
    }

    async fn finish_actor(&mut self) -> Result<Vec<u8>> {
        let Some(session) = self.take_active()? else { return Ok(self.previous.take().unwrap_or_default()) };
        tokio::select! {
            biased;
            _=self.cancelled.wait_for(|cancelled|*cancelled)=>Err(runtime("worker lease revoked")),
            result=session.finish()=>result,
        }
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
