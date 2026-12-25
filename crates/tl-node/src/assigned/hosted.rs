//! Joined compute receives Git and assignment metadata on a private stream.
//! Payload bytes flow directly between this node and object storage.
mod actor;
mod blocks;
mod dispatch;
pub(crate) use dispatch::pager;
mod pilot;
mod ports;
mod replay;
mod slice;
use super::*;
use tl_job::Capacity;
use tl_net::{Channel, Payload, PeerStream};
use tl_pack::WriteGrant;
use tl_stream::{BlockInfo, EditBlock, EditInput, PortMessage, RemoteInputs};

struct Lane<'a> {
    stream: &'a Channel<Payload>,
    ingress: tokio::sync::Mutex<mpsc::Receiver<bytes::Bytes>>,
    // Both the output writer and a worker invocation can need a grant.
    // Serialize the entire request, direct upload and receipt exchange.
    exchange: tokio::sync::Mutex<()>,
}
impl Lane<'_> {
    async fn capture<T>(
        &self,
        op: &tl_graph::OpNode,
        task: impl Future<Output = Result<T>>,
    ) -> Result<(T, Vec<tl_work::LogLine>)> {
        let (result, lines) = crate::process::logs::capture(op, task).await;
        if result.is_err() && !lines.is_empty() {
            let mut packet = vec![b'L'];
            serde_json::to_writer(&mut packet, &lines).map_err(runtime)?;
            self.stream.send(Payload::Bytes(packet.into())).await?;
        }
        Ok((result?, lines))
    }

    fn blobs(&self) -> tl_pack::WorkerBlobs<'_> {
        tl_pack::WorkerBlobs::joined(Box::new(move |packet, bytes| {
            Box::pin(async move {
                let queued = bytes.as_ref().map(|_| tl_pack::queue_upload());
                let _guard = self.exchange.lock().await;
                let mut data = vec![b'B'];
                serde_json::to_writer(&mut data, &packet).map_err(runtime)?;
                self.stream.send(Payload::Bytes(data.into())).await?;
                if let Some(data) = bytes {
                    let grant: WriteGrant = receive(self).await?;
                    drop(queued);
                    send(self, Ok(grant.upload(data).await?)).await?;
                    receive::<()>(self).await?;
                    Ok(tl_pack::BlobReply::Done)
                } else {
                    receive(self).await
                }
            })
        }))
    }
    async fn receive(&self) -> Result<bytes::Bytes> {
        self.ingress.lock().await.recv().await.ok_or_else(|| runtime("lost compute session"))
    }
}

async fn receive<T: serde::de::DeserializeOwned>(lane: &Lane<'_>) -> Result<T> {
    serde_json::from_slice(&lane.receive().await?).map_err(|_| invalid("invalid assignment metadata"))
}

async fn send<T: serde::Serialize>(lane: &Lane<'_>, reply: Result<T>) -> Result<()> {
    lane.stream.send(Payload::Bytes(serde_json::to_vec(&reply).map_err(runtime)?.into())).await
}

pub(crate) async fn serve(
    stream: &Channel<Payload>,
    capacity: &Capacity,
    cache: &crate::peers::Cache,
) -> Result<()> {
    loop {
        let (tx, rx) = mpsc::channel(1);
        let lane = Lane { stream, ingress: tokio::sync::Mutex::new(rx), exchange: Default::default() };
        let read = async {
            loop {
                let frame = stream.receive().await?.ok_or_else(|| runtime("lost compute session"))?;
                let Payload::Bytes(data) = &*frame else { return Err(invalid("unexpected compute frame")) };
                if data.is_empty() {
                    return Ok(());
                }
                tx.send(data.clone()).await.map_err(runtime)?;
            }
        };
        tokio::select! {
            result=read=>result?,
            result=dispatch::assignments(&lane,capacity,cache)=>return result,
        }
        // The execution future (including any active worker) is dropped before acknowledgement.
        stream.send(Payload::Bytes(Default::default())).await?;
    }
}

struct Remote<'a> {
    disk: u64,
    journal: std::sync::Mutex<Option<(u64, Vec<u8>)>>,
    upload_ns: AtomicU64,
    upload_bytes: AtomicU64,
    auto: pilot::Auto,
    lane: &'a Lane<'a>,
    inputs: RemoteInputs,
    task: Task<'a>,
    cache: &'a crate::peers::Cache,
    run: &'a str,
}
impl Remote<'_> {
    pub(super) async fn upload(&self, grant: WriteGrant, data: bytes::Bytes) -> Result<String> {
        let len = data.len() as u64;
        let started = Instant::now();
        let uploaded = grant.upload(data).await?;
        let ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64;
        self.upload_ns.fetch_add(ns, Ordering::Relaxed);
        self.upload_bytes.fetch_add(len, Ordering::Relaxed);
        Ok(uploaded)
    }
    fn files(&self) -> Result<tl_pack::WorkerBlobs<'_>> {
        self.cache.pipes.blobs_shared(
            self.run,
            self.auto.blob_temp.clone(),
            self.inputs.publisher(self.lane.blobs()).with_own_bytes(self.auto.own_blob_bytes.clone()),
        )
    }

    async fn compute(&self, mut worker: impl WorkerCall, sink: &mut impl Output) -> Result<u64> {
        let scopes = recovery::execute(self.task, self, &mut worker, sink).await?;
        match (self.inputs.actor.is_some(), worker.close().await?) {
            (true, Some(states)) => *self.journal.lock().unwrap() = Some((scopes, states)),
            (false, None) => (),
            _ => return Err(invalid("worker journal differs from its lease")),
        }
        Ok(scopes)
    }
    async fn checkpoint(&self) -> Result<()> {
        let Some(actor) = &self.inputs.actor else { return Ok(()) };
        let (scopes, states) =
            self.journal.lock().unwrap().take().ok_or_else(|| invalid("missing joined actor journal"))?;
        let (receipt, data) = actor.stage(scopes, states)?;
        let queued = tl_pack::queue_upload();
        if self.inputs.bundle {
            send(self.lane, Ok(PortMessage::<BlockInfo>::Actor(receipt))).await?;
        } else {
            send(self.lane, Ok(receipt)).await?;
        }
        let grant: WriteGrant = receive(self.lane).await?;
        drop(queued);
        send(self.lane, Ok(self.upload(grant, data).await?)).await
    }
}

impl Streams for Remote<'_> {
    fn spool(&self, domains: usize) -> Result<Box<dyn tl_exec::Lag>> {
        Ok(super::lag::queue(domains, self.disk))
    }
    fn join(&self) -> Option<tl_exec::Join> {
        let pool = self.files().ok()?.scratch();
        Some(std::sync::Arc::new(move |pages| pool.join(pages)))
    }
    type Input = BoxStream<'static, Result<RecordBatch>>;
    fn delivery_order(&self, unit: &tl_work::UnitKey, domain: &str, rows: usize) -> Result<Option<Vec<u32>>> {
        if !self.task.units.contains(unit) {
            return Err(tl_core::Error::PlanStale);
        }
        self.inputs.delivery_order(domain, rows)
    }
    async fn input(&self, read: Read<'_>) -> Result<Self::Input> {
        read.validate(self.task)?;
        let Read::Unit { slot, .. } = read else { return Err(invalid("unassigned checkpoint")) };
        self.inputs.input(slot).map(super::activity::input)
    }
    async fn literal(&self, destination: Destination) -> Result<PortReceipt> {
        let op = self.task.operation;
        let OpKind::Input(InputSpec::Inline(rows)) = &op.kind else {
            return Err(invalid("expected literal"));
        };
        self.persist(destination, stream::iter(tl_columns::literal_pages(&op.outputs[""], rows))).await
    }
    async fn persist(
        &self,
        destination: Destination,
        batches: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<PortReceipt> {
        let op = self.task.operation;
        if destination.output.node != op.id
            || destination.output.port.is_some()
            || !self.task.units.contains(&destination.unit)
        {
            return Err(invalid("unassigned destination"));
        }
        let generation = self.cache.generation();
        let batches =
            futures::StreamExt::map(batches, |b| b.and_then(|b| crate::host_values(&b).map(|()| b)));
        let schema = &op.outputs[""];
        let file = matches!(op.kind, OpKind::Input(InputSpec::External { .. })).then_some(schema);
        let frames =
            self.inputs.rewrite_filter(schema, self.files()?.promoting(batches, file), || self.files())?;
        let piped = self.auto.wrap(self.lane, self.files()?, self.inputs.pipe(frames));
        let blocks = BlockInfo::encode(&op.outputs[""], Some((&self.inputs, self.files()?)), piped);
        let written = self.write_blocks(blocks).await?;
        self.inputs.close_pipe().await;
        send(self.lane, Ok(None::<BlockInfo>)).await?;
        self.checkpoint().await?;
        if self.inputs.completion_order {
            send(self.lane, Ok(self.inputs.completion()?)).await?;
        }
        let receipt: PortReceipt = receive(self.lane).await?;
        if written && matches!(self.task.stage.mask, tl_work::MaskSpec::None) {
            self.cache.remember(generation, receipt.artifact.clone());
        }
        Ok(receipt)
    }
}

/// A joined node runs one unit into one dense port unless a bundle carries
/// several. A loop's stop decision is such a port with one `until` column.
pub(super) fn joined_assignment(task: Task<'_>, bundle: bool, actor: bool) -> Result<()> {
    let op = task.operation;
    if task.units.len() != 1
        || (!bundle && (op.outputs.len() != 1 || !op.outputs.contains_key("")))
        || actor == op.actors.is_empty()
        || !matches!(task.stage.mask, tl_work::MaskSpec::None | tl_work::MaskSpec::Changes(_))
    {
        return Err(invalid("joined node needs one dense output"));
    }
    Ok(())
}

async fn run(
    job: &JobAssignment,
    source: Arc<GitVfs>,
    mut inputs: RemoteInputs,
    lane: &Lane<'_>,
    cache: &crate::peers::Cache,
) -> Result<Vec<JobEvent>> {
    let start = Instant::now();
    super::activity::register(&job.lease.run)?;
    let JobTask::Execute(work) = &job.task else { return Err(invalid("expected execution")) };
    let mut task = crate::task(work, &job.lease);
    let selected;
    if let Some(change) = inputs.selection.take() {
        selected = refresh::selected(task, change);
        task.stage = &selected;
    }
    let op = task.operation;
    joined_assignment(task, inputs.bundle, inputs.actor.is_some())?;
    let unit = task.units.first().unwrap().clone();
    inputs.residency(&job.lease.store, op)?;
    inputs.warm(&cache.pipes, &job.lease.run, |hash| {
        cache.lookup(&job.lease.run, hash, false).or_else(|| cache.lookup(&job.lease.run, hash, true))
    })?;
    tokio::time::timeout(std::time::Duration::from_secs(30), inputs.attach(&cache.pipes))
        .await
        .map_err(|_| runtime("joined stream peer unavailable"))??;
    let previous = match &mut inputs.actor {
        Some(assignment) => assignment.restore().await?,
        None => None,
    };
    let remote = Remote {
        disk: job.resources.disk_bytes,
        journal: Default::default(),
        upload_ns: AtomicU64::default(),
        upload_bytes: AtomicU64::default(),
        auto: pilot::Auto::new(op, work.auto_pricing.clone()),
        lane,
        inputs,
        task,
        cache,
        run: &job.lease.run,
    };
    let (_keep, cancelled) = watch::channel(false);
    let (tx, mut rx) = mpsc::channel(4);
    let mut progress = Events::new(&job.lease, cancelled.clone(), tx);
    let reused = task.stage.sql_partitions.then(|| Arc::new(AtomicU64::default()));
    let file = matches!(op.kind, OpKind::Input(InputSpec::External { .. }))
        .then(|| files::Input::bind(job, &source, &cancelled, false))
        .transpose()?;
    let streams = &remote;
    let stop = cancelled.clone();
    let execution = async {
        let acquire = || async move {
            let mut previous = previous;
            ProcessWorker::group(job, || {
                let source = source.clone();
                let previous = previous.take();
                let stop = stop.clone();
                async move {
                    let python = std::env::var_os("TL_WORKER_PYTHON").map(PathBuf::from);
                    let mut worker =
                        ProcessWorker::joined(job, source, python, std::env::temp_dir(), stop, previous)?;
                    worker.blobs = Some(streams.files()?);
                    Ok(worker)
                }
            })
            .await
        };
        if streams.inputs.bundle || streams.inputs.completion_order {
            let ready = streams.inputs.completion_order;
            let (mut sink, frames) = outputs::pipe(op, ready)?;
            let compute = async {
                let scopes = streams.compute(acquire().await?, &mut sink).await?;
                let cached = sink.reused;
                sink.finish(scopes).await?;
                Ok((scopes, cached))
            };
            let persist = async {
                if streams.inputs.bundle {
                    return ports::persist(streams, frames).await;
                }
                let destination = Destination {
                    output: TargetPort { node: op.id.clone(), port: None },
                    unit: unit.clone(),
                };
                let receipt = streams.persist(destination, streams.inputs.canonical(frames)).await?;
                Ok(Map::from([(String::new(), receipt)]))
            };
            let ((scopes, cached), ports) = tokio::try_join!(compute, persist)?;
            return Ok((scopes, ports, 0, cached));
        }
        let (scopes, port, bytes, cached) = dense(
            task,
            streams,
            file.as_ref(),
            || Ok(streams.inputs.fields.clone()),
            |spec, tables| {
                let local = query(
                    &engine(job, reused.as_ref().map(|hits| (hits, streams.inputs.partition_cache())))?,
                    spec,
                    tables,
                    Some(streams.files()?),
                )?;
                let tail = streams.inputs.projection_tail(&op.outputs[""], spec.filtered())?;
                Ok(futures::StreamExt::chain(local, tail))
            },
            |mut sink| async move {
                let n = streams.compute(acquire().await?, &mut sink).await?;
                Ok((sink, n))
            },
        )
        .await?;
        Ok((scopes, Map::from([(String::new(), port)]), bytes, cached))
    };
    let ((scopes, ports, bytes, cached), logs) = lane.capture(op, execution).await?;
    send(lane, Ok(scopes)).await?;
    let coverage = receive(lane).await?;
    if remote.auto.dropped() {
        progress.persistence(tl_graph::PersistMode::Ephemeral).await?;
    }
    let mut report = task.complete(unit, ports, coverage, &mut progress).await?;
    report.metrics.bytes = bytes.saturating_add(remote.auto.own_blob_bytes());
    report.metrics.rows_cached = cached;
    report.metrics.activity = super::activity::snapshot(op);
    report.metrics.worker_s = start.elapsed().as_secs_f64();
    report.metrics.upload_s = remote.upload_ns.load(Ordering::Relaxed) as f64 / 1e9;
    report.metrics.upload_bytes = remote.upload_bytes.load(Ordering::Relaxed);
    report.metrics.logs = logs;
    report.metrics.rows_cached += reused.map_or(0, |r| r.load(Ordering::Relaxed));
    progress.finish(report).await?;
    Ok(std::iter::from_fn(|| rx.try_recv().ok()).collect())
}

async fn edit(lane: &Lane<'_>, input: EditInput) -> Result<()> {
    let mut blobs = lane.blobs();
    let (rows, keys, files, stored) =
        input.decode(tl_sql::arrow_schema(&input.fields())?, &mut blobs).await?;
    if keys.len() > 8192 {
        return Err(invalid("hosted edit exceeds the 8192 key budget"));
    }
    send(lane, Ok((rows.num_rows(), keys, files, stored))).await?;
    while let Some(part) = receive::<Option<EditBlock>>(lane).await? {
        let (changes, output) = input.apply(&rows, part, &mut blobs).await?;
        let (info, data) = output.unzip();
        let queued = data.as_ref().map(|_| tl_pack::queue_upload());
        send(lane, Ok((changes, info))).await?;
        if let Some(data) = data {
            let grant: WriteGrant = receive(lane).await?;
            drop(queued);
            send(lane, Ok(grant.upload(data).await?)).await?;
        }
    }
    Ok(())
}
