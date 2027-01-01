//! Units that other peers run. The stage travels as one stored value, and receipts tell everything about results.
mod crew;
mod needs;

use std::sync::PoisonError;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::StreamExt;
use serde::Serialize;
use tl_core::{Error, Map, Result, invalid, raw_hash, runtime};
use tl_graph::OpNode;
use tl_mesh::{LocalRunOwner, Mesh, OwnerEvent, RunOwner, StageNeeds};
use tl_storage::Storage;
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{
    Completion, Emitted, Extent, Journal, LogLine, PackReceipt, ParentOffset, PeerInfo, PortOutput,
    PortRoutes, RunStatus, UnitDetails, UnitUsage, WorkUnit,
};
use tokio::time::{MissedTickBehavior, interval};

use self::crew::Crew;
use self::needs::needs;
use super::units::{Assignment, Job, UnitRun, cancelled, fatal, seconds, stopped, take, tally};
use crate::engine::{Cluster, LocalEngine};

/// Actor states above this size are stored, since a receipt has to fit into one message.
const MAX_INLINE: usize = 256 << 10;
/// Output of user code that a receipt carries.
const MAX_LOGS: usize = 64 << 10;
/// Who ran a unit whose way nobody saw.
const UNKNOWN: &str = "unknown";

/// The first lines that fit into so many bytes.
fn within(mut logs: Vec<LogLine>, bytes: usize) -> Vec<LogLine> {
    let mut left = bytes;
    let fits = logs.iter().take_while(|line| {
        let size = line.line.len() + line.process.len() + line.stream.len() + 32;
        left.checked_sub(size).map(|rest| left = rest).is_some()
    });
    let count = fits.count();
    if let Some(cut) = logs.get_mut(count) {
        "further output of this unit is left out".clone_into(&mut cut.line);
        logs.truncate(count + 1);
    }
    logs
}

async fn store(engine: &LocalEngine, scope: &str, data: Bytes) -> Result<Extent> {
    let mut pack = engine.stores().storage().pack(scope);
    let extent = pack.push(data.clone(), raw_hash(&data))?;
    pack.finish().await?;
    Ok(extent)
}

async fn store_value(engine: &LocalEngine, scope: &str, value: &impl Serialize) -> Result<Extent> {
    store(engine, scope, encode_cbor(value)?.into()).await
}

/// What a unit left whose only call failed: no rows, and what the next attempt of the run has to repeat.
fn broken(assignment: &Assignment, unit: WorkUnit, error: &Error, emitted: Emitted) -> PackReceipt {
    let open = ParentOffset { parent_row: 0, child_start: 0, child_len: 0, completed: false };
    let message = match error {
        Error::Call(message) | Error::Runtime(message) => message.clone(),
        error => error.to_string(),
    };
    let ports = &assignment.operation.outputs;
    let (mut parent_offsets, mut union_routes) = (vec![open], Map::new());
    if ports.len() > 1 {
        let routes = PortRoutes { parent_offsets: std::mem::take(&mut parent_offsets), runs: Vec::new() };
        let port = PortOutput { routes, ..PortOutput::default() };
        union_routes = ports.keys().map(|name| (name.clone(), port.clone())).collect();
    }
    PackReceipt {
        run_id: unit.run_id,
        stage: unit.stage,
        partition: unit.partition,
        attempt: unit.attempt,
        pack_id: 0,
        scope: assignment.scope.clone(),
        extents: Vec::new(),
        blocks: Vec::new(),
        rows: 0,
        parent_offsets,
        union_routes,
        // There is nothing that the store could lack.
        durable: true,
        details: UnitDetails {
            failures: vec![(0, message)],
            emitted: Some(emitted),
            fatal: fatal(error),
            ..UnitDetails::default()
        },
    }
}

/// Run a unit for the owner of its run. An error means that the unit left nothing.
pub(crate) async fn serve(engine: &LocalEngine, unit: WorkUnit) -> Result<PackReceipt> {
    let stage = unit.inputs.first().ok_or_else(|| invalid("a unit came without its stage"))?;
    let data = engine.stores().storage().read(std::slice::from_ref(stage)).await?;
    let data = data.first().ok_or_else(|| invalid("a stage was not read"))?;
    let assignment: Assignment = decode_cbor(data)?;
    let unit = WorkUnit { inputs: Vec::new(), ..unit };
    let request = assignment.request(unit.clone())?;
    let (logs, evidence) = (request.logs.clone(), request.evidence.clone());
    let started = Instant::now();
    let mut receipt = match engine.services().executor.execute(request).await {
        Ok(receipt) => receipt,
        Err(error) => {
            let left = evidence.map(|left| left.lock().unwrap_or_else(PoisonError::into_inner).clone());
            // Another peer can still run a unit that did not get as far as its call, or that is no such call.
            let told = matches!(error, Error::Call(_)) || left != assignment.emitted;
            match left.filter(|_| told) {
                Some(left) => broken(&assignment, unit, &error, left),
                None => return Err(error),
            }
        }
    };
    // An executor that measures more has done so for this as well.
    let ran = u64::try_from(started.elapsed().as_micros()).ok();
    let usage = receipt.details.usage.get_or_insert_with(UnitUsage::default);
    usage.worker_us = usage.worker_us.or(ran);
    receipt.details.logs = within(take(&logs), MAX_LOGS);
    if let Some(Journal::Inline(states)) = &mut receipt.details.journal
        && states.len() > MAX_INLINE
    {
        let states = Bytes::from(std::mem::take(states));
        receipt.details.journal = Some(Journal::Stored(store(engine, &assignment.scope, states).await?));
    }
    Ok(receipt)
}

/// Whether the calls that a completion lacks are named one by one.
fn names_gaps(completion: &Completion) -> bool {
    let routes = completion.union_routes.values().flat_map(|routes| &routes.parent_offsets);
    let open = completion.parent_offsets.iter().chain(routes).any(|parent| !parent.completed);
    completion.completed == completion.scopes || open
}

fn no_worker(op: &OpNode) -> Error {
    // The calls were never made, so a retry can make them once there is a worker.
    Error::Call(format!("no worker is available for {}; start one with `tl node`", op.id))
}

/// Whether any peer takes work. The peers known so far only answer if one of them does.
async fn staffed(cluster: &Cluster) -> Result<bool> {
    let works = |peers: Vec<PeerInfo>| peers.iter().any(|peer| peer.cpu_millis > 0);
    Ok(works(cluster.mesh.peers().await?) || works(cluster.mesh.peers_now().await?))
}

/// Whether a peer other than this one takes work. Missing one that just joined only keeps a chain of stages here.
pub(super) async fn aided(cluster: &Cluster) -> Result<bool> {
    let own = cluster.mesh.peer_id();
    Ok(cluster.mesh.peers().await?.iter().any(|peer| peer.cpu_millis > 0 && peer.peer_id != own))
}

impl Job {
    /// Run all units, on the peers of the mesh if there are any that work.
    pub async fn run(&self) -> Result<Vec<UnitRun>> {
        let services = self.engine.services();
        let op = &self.assignment.operation;
        let here = services.executor.accepts(op);
        // What a peer gets is stored, so units with secrets stay here.
        let open = self.secrets.is_empty();
        match &services.cluster {
            Some(cluster) if open && staffed(cluster).await? => self.run_on(cluster).await,
            _ if here => self.run_here().await,
            _ if open => Err(no_worker(op)),
            _ => Err(invalid(format!(
                "{} reads secrets, which never leave this server, and the server runs no code of projects",
                op.id
            ))),
        }
    }

    /// Hand all units to the peers of the mesh, and wait for their receipts.
    pub async fn run_on(&self, cluster: &Cluster) -> Result<Vec<UnitRun>> {
        let done = self.hand_out(cluster).await;
        if done.is_err() {
            // Nobody waits for the rest any more. Without its run, the owner has forgotten the stage already.
            let _forgotten = cluster.owner.seal_stage(&self.run_id, &self.stage);
        }
        done
    }

    async fn hand_out(&self, cluster: &Cluster) -> Result<Vec<UnitRun>> {
        let stage = store_value(&self.engine, &self.assignment.scope, &self.assignment).await?;
        let mut units = self.units();
        for unit in &mut units {
            unit.inputs = vec![stage.clone()];
        }
        let (run_id, owner) = (&self.run_id, &cluster.owner);
        let ports: Vec<_> = self.assignment.operation.outputs.keys().cloned().collect();
        owner.declare_ports(run_id, &self.stage, if ports.len() == 1 { &[] } else { &ports })?;
        let needs = needs(&self.assignment.operation.hints)?;
        owner.declare_needs(run_id, &self.stage, needs.clone())?;
        if let Some(limit) = &self.limit {
            owner.limit_run(run_id, limit.clone())?;
        }
        let mut events = owner.subscribe(run_id)?;
        let mut crew = Crew::new(&units);
        crew.has_staff(cluster.mesh.peers().await?, &needs);
        owner.enqueue(run_id, units.clone())?;
        let mut stop = self.stop.clone();
        // Events can get lost, receipts cannot.
        let mut lost = interval(self.engine.services().heartbeat);
        lost.set_missed_tick_behavior(MissedTickBehavior::Delay);
        while crew.done.len() < units.len() {
            let event = tokio::select! {
                _ = lost.tick() => {
                    self.catch_up(owner, &mut crew)?;
                    if crew.stalled {
                        self.expect_staff(cluster, &mut crew, &needs).await?;
                    }
                    continue;
                }
                event = events.next() => event,
                () = stopped(&mut stop) => return Err(cancelled()),
            };
            match event {
                // Other stages of the run have the same owner.
                Some(OwnerEvent::Dispatched { unit, peer }) => {
                    if crew.open.contains(&unit) {
                        let assigned = self.live.assigned(&self.assignment.operation.id, &peer);
                        crew.waits.entry(unit.clone()).or_insert_with(|| crew.since.elapsed());
                        crew.at_work.insert(unit.clone(), assigned);
                        // Without the store, the next look at the peers has to do.
                        if let Ok(peers) = cluster.mesh.peers().await {
                            crew.note_able(
                                peers.iter().filter(|info| info.peer_id == peer && needs.fits(info)),
                            );
                        }
                        crew.workers.insert(unit, peer);
                        crew.stalled = false;
                    }
                }
                Some(OwnerEvent::Receipt(receipt)) => {
                    if receipt.stage == self.stage {
                        self.note(*receipt, &mut crew)?;
                    }
                }
                Some(OwnerEvent::Progress { .. }) => {}
                Some(OwnerEvent::Cancelled | OwnerEvent::Finished { status: RunStatus::Cancelled, .. }) => {
                    // Somebody asked the owner. The rest of the run has to know before this stage ends.
                    self.engine.stop_here(run_id).await?;
                    return Err(cancelled());
                }
                // Whoever worked on this may have left, and then nobody ever takes the rest.
                Some(OwnerEvent::PeerLost(_)) if !staffed(cluster).await? => {
                    return Err(no_worker(&self.assignment.operation));
                }
                Some(OwnerEvent::Finished { .. }) | None => {
                    let error = owner.last_error(run_id)?;
                    return Err(error.unwrap_or_else(|| runtime("the run stopped early")));
                }
                Some(OwnerEvent::PeerLost(_)) => self.catch_up(owner, &mut crew)?,
                Some(OwnerEvent::StallDetected { .. }) => {
                    self.catch_up(owner, &mut crew)?;
                    // The owner says this once, so the check repeats until something happens.
                    crew.stalled = true;
                    self.expect_staff(cluster, &mut crew, &needs).await?;
                }
            }
        }
        let completions = owner.fold_receipts(run_id, &self.stage).await?;
        let completions: Map<_, _> =
            completions.into_iter().map(|done| (done.unit_key.clone(), done)).collect();
        let mut attempts = Map::<u32, Vec<PackReceipt>>::new();
        for receipt in owner.accepted_receipts(run_id, &self.stage)? {
            attempts.entry(receipt.partition).or_default().push(receipt);
        }
        owner.seal_stage(run_id, &self.stage)?;
        let run = |unit: WorkUnit| {
            let attempts = attempts.remove(&unit.partition).unwrap_or_default();
            let place = (crew.workers.remove(&unit.unit_key), crew.waits.remove(&unit.unit_key));
            self.received(&unit, attempts, completions.get(&unit.unit_key), place)
        };
        units.into_iter().map(run).collect()
    }

    /// Fail if no live peer has what the rest of the stage needs. Nobody would ever take it.
    async fn expect_staff(&self, cluster: &Cluster, crew: &mut Crew, needs: &StageNeeds) -> Result<()> {
        // The peers known so far only answer if one of them will do.
        if crew.done.len() == crew.keys.len()
            || crew.has_staff(cluster.mesh.peers().await?, needs)
            || crew.has_staff(cluster.mesh.peers_now().await?, needs)
        {
            return Ok(());
        }
        let (op, needs) = (&self.assignment.operation, needs.to_string());
        if needs.is_empty() {
            return Err(no_worker(op));
        }
        // The calls were never made, so a retry can make them once there is such a worker.
        Err(Error::Call(format!(
            "no live worker has what {} needs ({needs}); start one that does with `tl node`, or lower its `tune`",
            op.id
        )))
    }

    /// Look for receipts whose event got lost.
    fn catch_up(&self, owner: &LocalRunOwner, crew: &mut Crew) -> Result<()> {
        let receipts = owner.accepted_receipts(&self.run_id, &self.stage)?;
        receipts.into_iter().try_for_each(|receipt| self.note(receipt, crew))
    }

    /// Note that a peer finished a unit, and tell whoever follows the run.
    fn note(&self, receipt: PackReceipt, crew: &mut Crew) -> Result<()> {
        if !crew.done.insert(receipt.partition) {
            return Ok(());
        }
        crew.stalled = false;
        let node = &self.assignment.operation.id;
        let rows = self.assignment.rows(receipt.partition)?;
        let took = receipt.details.usage.as_ref().and_then(|usage| usage.worker_us).unwrap_or_default();
        let assigned = crew.keys.get(&receipt.partition).and_then(|unit| {
            crew.open.remove(unit);
            crew.at_work.remove(unit)
        });
        let assigned = assigned.unwrap_or_else(|| self.live.assigned(node, UNKNOWN));
        assigned.sealed(node, tally(&Ok(receipt), rows.as_ref()), Duration::from_micros(took));
        Ok(())
    }

    /// What the attempts of a unit left together, as its owner counts them.
    fn received(
        &self,
        unit: &WorkUnit,
        mut attempts: Vec<PackReceipt>,
        completion: Option<&Completion>,
        (worker, waited): (Option<String>, Option<Duration>),
    ) -> Result<UnitRun> {
        // The next stage may run anywhere, so rows that only one peer has are no result.
        attempts.retain(|receipt| receipt.durable || !self.persist.durable());
        attempts.reverse();
        let mut attempts = attempts.into_iter();
        let newest = attempts.next().filter(|_| completion.is_some_and(names_gaps));
        let mut outcome = newest.ok_or_else(|| {
            invalid(format!("unit {} reported a result that is not stored in full", unit.partition))
        });
        let usage = outcome.as_ref().ok().and_then(|receipt| receipt.details.usage.clone());
        let usage = usage.unwrap_or_default();
        // First for this peer to send it, and then for the resources of the one that got it.
        let queued = usage.wait_us.map(Duration::from_micros);
        let wait = [waited, queued].into_iter().flatten().reduce(|waited, queued| waited + queued);
        let logs = outcome.as_ref().map(|receipt| receipt.details.logs.clone()).unwrap_or_default();
        let attempt = outcome.as_ref().map_or(unit.attempt, |receipt| receipt.attempt);
        // What was known before stays, unless the call failed again.
        let mut emitted = self.assignment.emitted.clone();
        if let Ok(receipt) = &mut outcome
            && let Some(left) = receipt.details.emitted.take()
        {
            emitted = Some(left);
            let failure = receipt.details.failures.pop();
            let message = failure.map(|(_, message)| message).unwrap_or_default();
            outcome = Err(if receipt.details.fatal { runtime(message) } else { Error::Call(message) });
        }
        Ok(UnitRun {
            logs,
            emitted,
            partition: unit.partition,
            attempt,
            worker: worker.unwrap_or_else(|| UNKNOWN.into()),
            rows: self.assignment.rows(unit.partition)?,
            call_key: self.call_key(unit),
            outcome,
            earlier: attempts.collect(),
            worker_s: usage.worker_us.map(seconds),
            wait_s: wait.map(|wait| wait.as_secs_f64()),
        })
    }
}
