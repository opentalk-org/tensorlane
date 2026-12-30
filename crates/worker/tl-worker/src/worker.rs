//! `LocalWorker`: admits the units of all runs on this node, runs them and reports what they stored.
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tl_core::{Error, Result, invalid, runtime};
use tl_graph::TargetPort;
use tl_mesh::PeerMesh;
use tl_objects::Tally;
use tl_tables::TableStore;
use tl_types::{PackReceipt, PeerId, WorkUnit};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::admission::{AdmissionController, PrefetchWindow};
use crate::background::Background;
use crate::exec::{Blobs, Host, Limits, StageRun, UnitReport, plan};
use crate::fusion::{FusedStage, MAX_BYTES, MAX_ROWS, MicroBatch, link};
use crate::gate::{Gate, Place};
use crate::lease::{Lease, Reserved};
use crate::metrics::{MetricCollector, WorkerMetrics, micros};
use crate::process::Sampler;
use crate::queue::{Admitted, Planned};
use crate::runs::{ActiveUnit, OwnerPulse, Runs, Stop};
use crate::stage::StageResolver;
use crate::{AdmissionBudget, Worker, WorkerConfig};

/// The stages of one chain and what they hold, which stays reserved until the last of them is gone.
struct Running {
    _place: Option<Place>,
    /// Until the resources are there. Then it is a part of `reserved`.
    active: Option<ActiveUnit>,
    tasks: JoinSet<Result<(usize, UnitReport)>>,
    reserved: Option<(Arc<Reserved>, oneshot::Receiver<()>)>,
    /// When somebody asked for the chain.
    queued: Instant,
}

/// Who tells this worker that owners are alive, and the task that listens.
struct Watch {
    pulse: Arc<dyn OwnerPulse>,
    _task: Background<()>,
}

/// The worker of one node. It holds no lease: the owner of a run decides what runs, and only this node knows
/// what fits.
pub struct LocalWorker {
    pub(crate) host: Arc<Host>,
    stages: Arc<dyn StageResolver>,
    pub(crate) admission: AdmissionController,
    pub(crate) window: PrefetchWindow,
    gate: Gate,
    runs: Runs,
    watch: Mutex<Option<Watch>>,
}

impl LocalWorker {
    /// `scratch` is a directory for overflow files, which have no names there.
    pub fn new(
        config: WorkerConfig,
        tables: TableStore,
        stages: Arc<dyn StageResolver>,
        scratch: impl Into<PathBuf>,
    ) -> Result<Self> {
        if config.owner_heartbeat_timeout_ms == 0 || config.tee_ram_cap_bytes == 0 {
            return Err(invalid("a worker needs a heartbeat timeout and RAM for its output"));
        }
        let (rows, bytes) = (1..=MAX_ROWS, 1..=MAX_BYTES);
        if !rows.contains(&config.fused_batch_max_rows) || !bytes.contains(&config.fused_batch_max_bytes) {
            return Err(invalid(format!(
                "a micro-batch holds 1 to {MAX_ROWS} rows and 1 to {MAX_BYTES} bytes"
            )));
        }
        static STORES: AtomicU64 = AtomicU64::new(0);
        let admission = AdmissionController::new(config.budget);
        let window = PrefetchWindow::new(config.prefetch_window, admission.clone());
        let host = Host {
            config,
            tables,
            store: STORES.fetch_add(1, Ordering::Relaxed),
            mesh: None,
            scratch: scratch.into(),
            metrics: MetricCollector::default(),
            gpu: Sampler::default(),
            limits: Limits::default(),
        };
        let (host, runs, watch) = (Arc::new(host), Runs::default(), Mutex::default());
        Ok(Self { host, stages, admission, window, gate: Gate::default(), runs, watch })
    }

    /// Shuffle through `mesh`, and stop the runs whose owner it no longer hears. Needs a tokio runtime.
    pub fn with_mesh(mut self, mesh: Arc<PeerMesh>) -> Result<Self> {
        let host = Arc::get_mut(&mut self.host).ok_or(Error::PlanStale)?;
        host.mesh = Some(mesh.clone());
        self.watch_owners(mesh);
        Ok(self)
    }

    /// Stop the runs of every owner that stays silent for `owner_heartbeat_timeout_ms`, both to `pulse` and to
    /// `owner_alive`. Ends with the worker.
    pub fn watch_owners(&self, pulse: Arc<dyn OwnerPulse>) {
        let limit = self.silence_limit();
        let (runs, local) = (self.runs.clone(), self.host.config.peer_id.clone());
        let source = pulse.clone();
        let task = Background::spawn(async move {
            let mut aborts = JoinSet::new();
            loop {
                let (silent, next) = runs.silent(&local, &*source, limit);
                for expired in silent {
                    if let Some(units) = runs.expire(&expired) {
                        aborts.spawn(units.stop());
                    }
                }
                while aborts.try_join_next().is_some() {}
                // At the next deadline, and often enough for an owner that is new.
                tokio::time::sleep(next.min(limit / 8).max(Duration::from_millis(1))).await;
            }
        });
        *self.watch.lock().unwrap_or_else(PoisonError::into_inner) = Some(Watch { pulse, _task: task });
    }

    fn silence_limit(&self) -> Duration {
        Duration::from_millis(self.host.config.owner_heartbeat_timeout_ms)
    }

    /// Name the peer that owns `run_id`. Only the units of runs with an owner stop when it falls silent.
    pub fn own_run(&self, run_id: &str, owner: PeerId) {
        self.runs.own(run_id, owner);
    }

    /// An explicit sign of life from the owner of `run_id`.
    pub fn owner_alive(&self, run_id: &str) {
        self.runs.hear(run_id);
    }

    /// The run ended, so nobody waits for its owner any more.
    pub fn finish_run(&self, run_id: &str) {
        self.runs.disown(run_id);
    }

    /// Stop all units of `run_id` and return how many there were. They have released everything by then.
    pub async fn cancel_run(&self, run_id: &str) -> u64 {
        self.runs.abort(run_id).await
    }

    /// Run at most `chains` at once from now on. Those that run already go on.
    pub fn scale(&self, chains: usize) {
        self.gate.limit(chains);
    }

    /// Whether this worker takes work at all.
    pub fn is_open(&self) -> bool {
        self.gate.is_open()
    }

    /// Take no more work, turn away what waits, and return once all that runs is done.
    pub async fn drain(&self) {
        self.gate.close();
        self.gate.emptied().await;
    }

    /// Take no more work and stop all of it.
    pub async fn stop(&self) {
        self.gate.close();
        self.runs.abort_all().await;
        self.gate.emptied().await;
    }

    pub fn admission(&self) -> &AdmissionController {
        &self.admission
    }

    pub fn collector(&self) -> &MetricCollector {
        &self.host.metrics
    }

    /// `execute_unit` with everything that a receipt cannot say.
    pub async fn run_unit(&self, unit: WorkUnit) -> Result<UnitReport> {
        let limit = self.micro_batch(usize::MAX, usize::MAX);
        self.run_chain(vec![unit], limit).await?.pop().ok_or(Error::PlanStale)
    }

    /// `execute_fused` with everything that the receipts cannot say.
    pub async fn run_fused(&self, fused: FusedStage) -> Result<Vec<UnitReport>> {
        let limit = self.micro_batch(fused.micro_batch_rows, fused.micro_batch_bytes);
        self.run_chain(fused.stages, limit).await
    }

    fn micro_batch(&self, rows: usize, bytes: usize) -> MicroBatch {
        let config = &self.host.config;
        MicroBatch {
            rows: rows.min(config.fused_batch_max_rows),
            bytes: bytes.min(config.fused_batch_max_bytes),
        }
    }

    async fn run_chain(&self, units: Vec<WorkUnit>, limit: MicroBatch) -> Result<Vec<UnitReport>> {
        let run_id = units.first().ok_or_else(|| invalid("a chain needs at least one stage"))?.run_id.clone();
        if units.iter().any(|unit| unit.run_id != run_id) {
            return Err(invalid("the stages of a chain belong to different runs"));
        }
        let active = self.runs.enter(&run_id);
        let metrics: Vec<_> = units.iter().map(|_| self.host.metrics.start_unit()).collect();
        let mut stop = active.stop.clone();
        let mut running = Running {
            _place: None,
            active: Some(active),
            tasks: JoinSet::new(),
            reserved: None,
            queued: Instant::now(),
        };
        let reports = tokio::select! {
            biased;
            () = stop.wait() => Err(Stop::error()),
            reports = self.run_admitted(units, limit, &mut running) => reports,
        };
        // Some stages may still run after the first error, or because the run was stopped.
        running.tasks.shutdown().await;
        match &reports {
            Ok(_) => metrics.into_iter().for_each(|metric| metric.complete()),
            Err(_) => drop(metrics),
        }
        if let Some((reserved, ended)) = running.reserved.take() {
            drop(reserved);
            // Processes hold it until they have been reaped. Nobody sends, so the end is always an error.
            let _ended = ended.await;
        }
        reports
    }

    /// Resolve all stages of a chain, each with the output of the previous one as its input.
    async fn plan(&self, units: Vec<WorkUnit>) -> Result<Vec<Planned>> {
        let (count, mut planned) = (units.len(), Vec::<Planned>::with_capacity(units.len()));
        for unit in units {
            let mut spec = self.stages.resolve(&unit).await?;
            if spec.operation.id != unit.node {
                return Err(invalid(format!(
                    "the stage of {} was resolved to {}",
                    unit.node, spec.operation.id
                )));
            }
            if let Some(Planned { spec: previous, .. }) = planned.last() {
                spec.follow(&previous.operation.id)?;
                spec.upstream_schema = previous.operation.outputs.values().next().cloned();
            }
            if planned.len() + 1 < count && spec.operation.outputs.len() != 1 {
                return Err(invalid("a stage with several outputs can only end a chain"));
            }
            let budget = plan(&spec, &unit, &self.host.config)?;
            planned.push(Planned { unit, spec, budget });
        }
        Ok(planned)
    }

    async fn run_admitted(
        &self,
        units: Vec<WorkUnit>,
        limit: MicroBatch,
        running: &mut Running,
    ) -> Result<Vec<UnitReport>> {
        running._place = Some(self.gate.enter().await?);
        let planned = self.plan(units).await?;
        let Admitted { guard, mut warm, mut reading } = self.admit_chain(&planned).await?;
        let active = running.active.take().ok_or(Error::PlanStale)?;
        let stop = active.stop.clone();
        let (reserved, ended) = Reserved::new(guard, active);
        // Before the next wait, so that the processes are never without a reservation.
        warm.iter_mut().flatten().for_each(|warm| warm.join(Lease::Unit(reserved.clone())));
        running.reserved = Some((reserved.clone(), ended));
        let mut prefetched = match &mut reading {
            Some(reading) => Some(reading.join().await??),
            None => None,
        };

        let (count, waited_us) = (planned.len(), micros(running.queued));
        let mut upstream = None;
        for (index, (Planned { unit, spec, budget }, warm)) in planned.into_iter().zip(warm).enumerate() {
            let input = upstream.take();
            let host = self.host.for_unit();
            let blobs = Blobs::of_stage(&host, &unit, &spec, input.as_ref(), &budget)?;
            let mut next = None;
            if index + 1 < count {
                let (port, schema) = spec.operation.outputs.first_key_value().ok_or(Error::PlanStale)?;
                let port = (!port.is_empty()).then(|| port.clone());
                let target = TargetPort { node: spec.operation.id.clone(), port };
                let metrics = host.metrics.clone();
                let (link, end) = link(target, schema.clone(), blobs.clone(), limit, metrics)?;
                (next, upstream) = (Some(link), Some(end));
            }
            let stage = StageRun {
                host,
                unit,
                spec,
                budget,
                reserved: reserved.clone(),
                blobs,
                upstream: input,
                next,
                prefetched: prefetched.take(),
                stop: stop.clone(),
                waited_us,
                started: Instant::now(),
            };
            running.tasks.spawn(Tally::carry(async move { Ok((index, stage.run(warm).await?)) }));
        }
        let mut reports: Vec<_> = (0..count).map(|_| None).collect();
        while let Some(done) = running.tasks.join_next().await {
            let (index, report) = done.map_err(runtime)??;
            reports[index] = Some(report);
        }
        reports.into_iter().collect::<Option<_>>().ok_or(Error::PlanStale)
    }
}

/// What the `Worker` trait returns for a unit. One without any result is an error.
fn receipt(report: UnitReport) -> Result<PackReceipt> {
    let PackReceipt { parent_offsets, union_routes, .. } = &report.receipt;
    let ports = union_routes.values().flat_map(|port| &port.routes.parent_offsets);
    let nothing = parent_offsets.iter().chain(ports).all(|parent| !parent.completed);
    match report.failures.first() {
        Some((_, message)) if nothing => Err(Error::Call(message.clone())),
        _ => Ok(report.into_receipt()),
    }
}

#[async_trait]
impl Worker for LocalWorker {
    /// Whether the resources are free right now. `execute_unit` waits for them and holds them.
    fn admit(&self, required: &AdmissionBudget) -> bool {
        required.fits_within(&self.admission.obtainable())
    }

    async fn execute_unit(&self, unit: WorkUnit) -> Result<PackReceipt> {
        receipt(self.run_unit(unit).await?)
    }

    async fn execute_fused(&self, fused: FusedStage) -> Result<Vec<PackReceipt>> {
        self.run_fused(fused).await?.into_iter().map(receipt).collect()
    }

    /// Has no effect on a run whose owner was heard within the limit after all.
    async fn on_owner_heartbeat_lost(&self, run_id: &str) -> Result<u64> {
        let pulse = {
            let watch = self.watch.lock().unwrap_or_else(PoisonError::into_inner);
            watch.as_ref().map(|watch| watch.pulse.clone())
        };
        match self.runs.lost(run_id, pulse.as_deref(), self.silence_limit()) {
            Some(units) => Ok(units.stop().await),
            None => Ok(0),
        }
    }

    fn metrics(&self) -> WorkerMetrics {
        self.host.metrics.snapshot()
    }
}
