//! Units that other peers run. The stage travels as one stored value, and receipts tell everything about results.
use bytes::Bytes;
use futures_util::StreamExt;
use serde::Serialize;
use tl_core::{Error, Map, Result, invalid, raw_hash, runtime};
use tl_graph::OpNode;
use tl_mesh::{Mesh, OwnerEvent, RunOwner};
use tl_storage::Storage;
use tl_tables::{decode_cbor, encode_cbor};
use tl_types::{Completion, Extent, Journal, LogLine, PackReceipt, PeerInfo, RunStatus, UnitKey, WorkUnit};

use super::units::{Assignment, Job, UnitRun, cancelled, stopped, take};
use crate::engine::{Cluster, LocalEngine};

/// Actor states above this size are stored, since a receipt has to fit into one message.
const MAX_INLINE: usize = 256 << 10;
/// Output of user code that a receipt carries.
const MAX_LOGS: usize = 64 << 10;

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

/// Run a unit for the owner of its run. An error means that the unit left nothing.
pub(crate) async fn serve(engine: &LocalEngine, unit: WorkUnit) -> Result<PackReceipt> {
    let stage = unit.inputs.first().ok_or_else(|| invalid("a unit came without its stage"))?;
    let data = engine.stores().storage().read(std::slice::from_ref(stage)).await?;
    let data = data.first().ok_or_else(|| invalid("a stage was not read"))?;
    let assignment: Assignment = decode_cbor(data)?;
    let unit = WorkUnit { inputs: Vec::new(), ..unit };
    let request = assignment.request(unit)?;
    let logs = request.logs.clone();
    let mut receipt = engine.services().executor.execute(request).await?;
    // Of a unit that failed, only the error reaches the owner.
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
        let stage = store_value(&self.engine, &self.assignment.scope, &self.assignment).await?;
        let mut units = self.units();
        for unit in &mut units {
            unit.inputs = vec![stage.clone()];
        }
        let (run_id, owner) = (&self.run_id, &cluster.owner);
        let ports: Vec<_> = self.assignment.operation.outputs.keys().cloned().collect();
        owner.declare_ports(run_id, &self.stage, if ports.len() == 1 { &[] } else { &ports })?;
        let mut events = owner.subscribe(run_id)?;
        owner.enqueue(run_id, units.clone())?;
        let mut stop = self.stop.clone();
        let mut workers = Map::<UnitKey, String>::new();
        let mut open = units.len();
        while open > 0 {
            let event = tokio::select! {
                event = events.next() => event,
                () = stopped(&mut stop) => return Err(cancelled()),
            };
            match event {
                Some(OwnerEvent::Dispatched { unit, peer }) => drop(workers.insert(unit, peer)),
                Some(OwnerEvent::Cancelled | OwnerEvent::Finished { status: RunStatus::Cancelled, .. }) => {
                    // Somebody asked the owner. The rest of the run has to know before this stage ends.
                    self.engine.stop_here(run_id).await?;
                    return Err(cancelled());
                }
                // Whoever worked on this may have left, and then nobody ever takes the rest.
                Some(OwnerEvent::StallDetected { .. } | OwnerEvent::PeerLost(_))
                    if !staffed(cluster).await? =>
                {
                    return Err(no_worker(&self.assignment.operation));
                }
                Some(OwnerEvent::Finished { .. }) | None => {
                    let error = owner.last_error(run_id)?;
                    return Err(error.unwrap_or_else(|| runtime("the run stopped early")));
                }
                // Events can get lost, receipts cannot.
                Some(_) => {
                    let receipts = owner.accepted_receipts(run_id, &self.stage)?;
                    let known: tl_core::Set<_> = receipts.iter().map(|receipt| receipt.partition).collect();
                    open = units.iter().filter(|unit| !known.contains(&unit.partition)).count();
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
            let worker = workers.remove(&unit.unit_key);
            self.received(&unit, attempts, completions.get(&unit.unit_key), worker)
        };
        units.into_iter().map(run).collect()
    }

    /// What the attempts of a unit left together, as its owner counts them.
    fn received(
        &self,
        unit: &WorkUnit,
        mut attempts: Vec<PackReceipt>,
        completion: Option<&Completion>,
        worker: Option<String>,
    ) -> Result<UnitRun> {
        // The next stage may run anywhere, so rows that only one peer has are no result.
        attempts.retain(|receipt| receipt.durable || !self.persist.durable());
        attempts.reverse();
        let mut attempts = attempts.into_iter();
        let newest = attempts.next().filter(|_| completion.is_some_and(names_gaps));
        let outcome = newest.ok_or_else(|| {
            invalid(format!("unit {} reported a result that is not stored in full", unit.partition))
        });
        let logs = outcome.as_ref().map(|receipt| receipt.details.logs.clone()).unwrap_or_default();
        Ok(UnitRun {
            logs,
            // A peer that failed only tells the error, so what was known before stays.
            emitted: self.assignment.emitted.clone(),
            partition: unit.partition,
            attempt: outcome.as_ref().map_or(unit.attempt, |receipt| receipt.attempt),
            worker: worker.unwrap_or_else(|| "unknown".into()),
            rows: self.assignment.rows(unit.partition)?,
            call_key: self.call_key(unit),
            outcome,
            earlier: attempts.collect(),
            worker_s: None,
            wait_s: None,
        })
    }
}
