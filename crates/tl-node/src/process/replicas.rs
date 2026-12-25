//! One staged checkout per lease. Each replica owns its interpreter, socket,
//! blob grants and frame credits. Drain a bounded page per replica in order.
use super::*;
use futures::{StreamExt, future::try_join_all, stream};
use tl_core::{Error, Set};
use tl_exec::Emission;
use tokio::sync::mpsc;

pub(crate) struct Replicas<'job>(Vec<ProcessWorker<'job>>);

impl<'job> ProcessWorker<'job> {
    pub(super) fn keep_session(&mut self) {
        // Maps, keys and windows can span many pages. Keep one worker
        // process for this lease only, starting on its first nonempty call.
        if self.op.actors.is_empty()
            && (self.op.stream_driver().is_some()
                || matches!(&self.op.kind, OpKind::Compute {call, ..}
                    if matches!(call.scope, tl_graph::InvocationScope::Keyed {..} | tl_graph::InvocationScope::Window {..} | tl_graph::InvocationScope::Ranks {..}))
                || self.op.hints.contains_key("timeout")
                || self.op.hints.contains_key("retries"))
        {
            self.session = Some(wire::Session::default());
        }
    }
    async fn leased(
        job: &'job JobAssignment,
        source: Arc<GitVfs>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
        access: &impl tl_pack::AssignedStreams,
    ) -> Result<Self> {
        job.validate()?;
        let mut worker = Self::open(job, source, python, scratch, cancelled)?;
        worker.blobs = Some(access.worker_blobs());
        worker.keep_session();
        if let Some(tl_job::JobInput::Actor { execution }) = worker.work.inputs.get(tl_graph::ACTOR_STATE) {
            let state = access.actor_state(&worker.op.actors[0], execution).await?;
            worker.restore(state)?;
        }
        Ok(worker)
    }

    pub(crate) async fn replicas(
        job: &'job JobAssignment,
        source: Arc<GitVfs>,
        python: Option<PathBuf>,
        scratch: PathBuf,
        cancelled: watch::Receiver<bool>,
        access: &impl tl_pack::AssignedStreams,
    ) -> Result<Replicas<'job>> {
        Self::group(job, || {
            Self::leased(job, source.clone(), python.clone(), scratch.clone(), cancelled.clone(), access)
        })
        .await
    }

    pub(crate) async fn group<F: Future<Output = Result<Self>>>(
        job: &JobAssignment,
        mut open: impl FnMut() -> F,
    ) -> Result<Replicas<'job>> {
        let width = job.resources.processes.clamp(1, 64) as usize;
        let mut workers = Vec::with_capacity(width);
        for _ in 0..width {
            let mut worker = open().await?;
            if width > 1 {
                if !worker.op.replicable() {
                    return Err(invalid("replicas require independent calls"));
                }
                worker.session.get_or_insert_default();
                worker.disk /= width as u64;
                worker.limit /= width;
                worker.credit = Arc::new(Semaphore::new(worker.limit));
            }
            workers.push(worker);
        }
        Ok(Replicas(workers))
    }
}

struct Forward {
    tx: mpsc::Sender<Emission>,
    start: usize,
    missing: Option<Vec<(u32, String)>>,
    rows: Map<Option<tl_graph::PortId>, u64>,
    /// The rows a concurrent map returned, which come in any order.
    tagged: Option<Set<u32>>,
}

impl Forward {
    /// Which of its `scopes` a map call that ended without naming them never
    /// returned. Rows of the other replicas, and earlier ones of this one,
    /// have been passed on already and must not count as failed.
    fn unreturned(&mut self, scopes: u64, detail: &str) -> bool {
        if let (Some(returned), Some(missing)) = (&self.tagged, &mut self.missing) {
            let known =
                missing.iter().map(|(row, _)| *row).chain(returned.iter().copied()).collect::<Set<_>>();
            let message = Error::Call(detail.into()).to_string();
            let rest = (0..scopes as u32).filter(|row| !known.contains(row));
            missing.extend(rest.map(|row| (row, message.clone())));
            return true;
        }
        let returned = self.rows.values().copied().max().unwrap_or(0);
        let whole = self.rows.values().all(|rows| *rows == returned);
        let Some(missing) = self.missing.as_mut().filter(|_| whole && returned < scopes) else {
            return false;
        };
        let message = Error::Call(detail.into()).to_string();
        missing.extend((returned as u32..scopes as u32).map(|row| (row, message.clone())));
        true
    }
}

impl Output for Forward {
    fn missing(&mut self) -> Option<&mut Vec<(u32, String)>> {
        self.missing.as_mut()
    }
    fn completion_order(&self) -> bool {
        self.tagged.is_some()
    }
    async fn emit(&mut self, mut item: Emission) -> Result<()> {
        if let Some(parent) = &mut item.parent {
            if let Some(returned) = &mut self.tagged {
                returned.insert(u32::try_from(*parent).map_err(runtime)?);
            }
            *parent += self.start as u64;
        }
        *self.rows.entry(item.port.clone()).or_default() += item.batch.num_rows() as u64;
        self.tx.send(item).await.map_err(|_| runtime("replica output closed"))
    }
}

impl WorkerCall for Replicas<'_> {
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        self.0.iter_mut().filter_map(WorkerCall::compute_sample).max()
    }
    fn parallelism(&self) -> usize {
        self.0.len()
    }

    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let replicas = self.0.len();
        let width = input.width().unwrap_or(1) as usize;
        let scopes = output.scopes();
        // A shared live cursor or a single closed scope uses one process.
        // `tune * { replicas = N }` must not reject such an invocation.
        // A concurrent map with a gap-capable sink names each returned row,
        // so its replicas can share it.
        let tagged = output.completion_order() && output.missing().is_some();
        let live = output.completion_order() && !tagged;
        if replicas == 1 || scopes <= width as u64 || live || input.streaming() {
            return self.0[0].call(input, output).await;
        }
        let op = self.0[0].op;
        if !input.bound_to(op, output) {
            return Err(invalid("replicated invocation differs from its lease"));
        }
        self.0[0].prepare().await?;
        let root = self.0[0].stage.clone();
        let mut parts = input.split(scopes, replicas)?;
        let previous = output.missing().map(|m| m.len());
        let map = matches!(&op.kind, OpKind::Compute { shape: tl_graph::ComputeShape::Map1To1, .. });
        loop {
            let mut calls = Vec::new();
            let mut streams = Vec::new();
            let retain = previous.is_some();
            // Throttling never changes the admitted vectors or their
            // offsets. It only reduces simultaneous process calls.
            for worker in self.0.iter_mut().take(limits::width(replicas)) {
                let Some(part) = parts.next().transpose()? else { break };
                worker.stage = root.clone();
                worker.source = None;
                let (start, scopes) = (part.start, part.scopes());
                let (tx, rx) = mpsc::channel(1);
                streams.push(rx);
                calls.push(async move {
                    let mut sink = Forward {
                        tx,
                        start,
                        missing: retain.then(Vec::new),
                        rows: Map::new(),
                        tagged: tagged.then(Set::new),
                    };
                    match part.invoke(worker, &mut sink).await {
                        Err(Error::Call(detail)) if tagged && sink.unreturned(scopes, &detail) => {}
                        Err(Error::Call(_)) if sink.missing.as_ref().is_some_and(|m| !m.is_empty()) => {}
                        Err(Error::Call(detail)) if map && sink.unreturned(scopes, &detail) => {}
                        result => result?,
                    }
                    let mut gaps = sink.missing.unwrap_or_default();
                    for (offset, _) in &mut gaps {
                        *offset += start as u32;
                    }
                    Ok::<_, Error>(gaps)
                });
            }
            if calls.is_empty() {
                if let Some(i) = previous
                    && let Some((_, message)) = output.missing().and_then(|m| m.get(i))
                {
                    return Err(Error::Call(message.clone()));
                }
                return Ok(());
            }
            let drain = async {
                if tagged {
                    let rows = streams.into_iter().map(|rx| {
                        let next = |mut rx: mpsc::Receiver<_>| async move { Some((rx.recv().await?, rx)) };
                        stream::unfold(rx, next).boxed()
                    });
                    let mut rows = stream::select_all(rows);
                    while let Some(item) = rows.next().await {
                        output.emit(item).await?;
                    }
                    return Ok(());
                }
                for mut rx in streams {
                    while let Some(item) = rx.recv().await {
                        output.emit(item).await?;
                    }
                }
                Ok::<_, Error>(())
            };
            let (gaps, ()) = tokio::try_join!(try_join_all(calls), drain)?;
            if let Some(missing) = output.missing() {
                missing.extend(gaps.into_iter().flatten());
            }
        }
    }

    fn cancelled(&self) -> bool {
        self.0.iter().any(WorkerCall::cancelled)
    }

    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        let mut replies = try_join_all(self.0.iter_mut().map(WorkerCall::close)).await?;
        Ok(replies.pop().flatten())
    }

    fn actor_log(&self) -> &Map<BucketKey, CheckpointRef> {
        self.0[0].actor_log()
    }
}
