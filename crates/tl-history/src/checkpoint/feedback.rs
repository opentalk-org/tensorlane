//! Loop transitions share the table journal encoding. A digest commits
//! to prior barriers without keeping all earlier payloads live.
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result, Set, digest, invalid};
use tl_db::{Transaction, encode};
use tl_graph::{ActorId, NodeId, OpKind, OpNode};
use tl_owner::Owner;
use tl_storage::ObjectStore;
use tl_stream::Checkpoint;
use tl_work::Coverage;

#[derive(Clone, Serialize, Deserialize)]
struct Position {
    log: Checkpoint,
    last: Hash,
}

#[derive(Serialize, Deserialize)]
pub struct Barrier {
    iteration: u64,
    previous: Option<Hash>,
    positions: Map<ActorId, Option<Position>>,
}

pub fn barrier_coverage(mut dense: Coverage, order: Hash) -> Coverage {
    dense.root = digest("loop-transitions-v1", [&dense.root, &order]);
    dense.order = order;
    dense
}

impl Barrier {
    /// The positions each actor's predecessor call left behind.
    async fn start<S: ObjectStore>(
        store: &Owner<S>,
        actors: &Set<ActorId>,
        parents: &Map<ActorId, (NodeId, Hash)>,
    ) -> Result<Self> {
        let mut positions = actors.iter().map(|id| (id.clone(), None)).collect::<Map<_, _>>();
        let (logs, locations) = store.read(|tx, f| {
            let mut locations = Vec::new();
            let mut logs = Vec::new();
            let mut remaining = 64 * tl_pack::MIB as u64;
            for (id, (parent, execution)) in parents {
                if !actors.contains(id) {
                    return Err(Error::PlanStale);
                }
                if let Some((log, location)) = crate::proofs::actor_checkpoint(tx, f, parent, execution, id)?
                {
                    remaining = remaining
                        .checked_sub(log.bytes)
                        .ok_or_else(|| invalid("loop actor imports exceed capacity"))?;
                    locations.push(location);
                    logs.push(log);
                }
            }
            Ok((logs, locations))
        })?;
        for (log, data) in logs.into_iter().zip(store.ranges(&locations).await?) {
            let state = data.rsplit(|b| *b == b'\n').next().ok_or(Error::PlanStale)?;
            if state != b"[]" {
                positions.insert(
                    log.actor.clone(),
                    Some(Position { log, last: tl_stream::actor_state_hash(state) }),
                );
            }
        }
        Ok(Self { iteration: 0, previous: None, positions })
    }

    /// The positions after a loop's last iteration, read from each body
    /// actor's last call site. An actor without a call keeps no position.
    pub async fn last<S: ObjectStore>(
        store: &Owner<S>,
        body: &tl_graph::DesiredGraph,
        calls: &Map<ActorId, (NodeId, Hash)>,
        iterations: u32,
        loop_id: &NodeId,
    ) -> Result<Self> {
        let actors = body.actors.keys().cloned().collect();
        let mut barrier = Self::start(store, &actors, calls).await?;
        barrier.iteration = u64::from(iterations);
        // Each iteration was sealed as its own operation; the chain of
        // earlier barriers is the loop's identity and iteration count.
        barrier.previous =
            (iterations > 1).then(|| digest("loop-iterations", [&loop_id.0, &iterations.to_string()]));
        barrier.check_size()?;
        Ok(barrier)
    }

    pub fn save(&self, tx: &dyn Transaction) -> Result<Hash> {
        tl_owner::save_record(tx, &encode(self)?)
    }

    fn check_size(&self) -> Result<()> {
        let mut remaining = 64 * tl_pack::MIB as u64;
        for (id, pos) in &self.positions {
            if let Some(pos) = pos {
                if &pos.log.actor != id {
                    return Err(Error::PlanStale);
                }
                remaining = remaining
                    .checked_sub(pos.log.bytes)
                    .ok_or_else(|| invalid("loop actor recovery exceeds capacity"))?;
            }
        }
        Ok(())
    }

    fn load(tx: &dyn Transaction, hash: &str, iteration: u64) -> Result<Self> {
        let barrier: Self = tl_owner::load_record(tx, hash)?;
        if barrier.iteration != iteration
            || barrier.positions.is_empty()
            || (iteration == 1) != barrier.previous.is_none()
        {
            return Err(Error::PlanStale);
        }
        Ok(barrier)
    }

    pub(crate) fn verify(
        tx: &dyn Transaction,
        coverage: &Coverage,
        actor: Option<&ActorId>,
    ) -> Result<(Self, Option<(Checkpoint, tl_pack::Location)>)> {
        let saved = Self::load(tx, &coverage.order, coverage.scopes)?;
        if actor.is_some_and(|id| !saved.positions.contains_key(id)) {
            return Err(Error::PlanStale);
        }
        saved.check_size()?;
        let mut state = None;
        for p in saved.positions.values().flatten() {
            let location = crate::checkpoint::verify(&p.log, tx, p.log.scopes)?;
            if actor == Some(&p.log.actor) {
                state = Some((p.log.clone(), location));
            }
        }
        Ok((saved, state))
    }
}

pub(crate) fn attach(tx: &dyn Transaction, op: &OpNode, coverage: &Coverage, execution: &str) -> Result<()> {
    if let OpKind::Loop { body, .. } = &op.kind
        && !body.actors.is_empty()
    {
        let (saved, _) = Barrier::verify(tx, coverage, None)?;
        if saved.positions.keys().ne(body.actors.keys()) {
            return Err(Error::PlanStale);
        }
        let keys: Set<_> = saved.positions.values().flatten().map(|p| p.log.states.0.as_str()).collect();
        let ids = keys.into_iter().collect::<Vec<_>>();
        for port in op.outputs.keys() {
            tx.attach(&tl_owner::port_id(execution, port), &ids)?;
        }
    } else if let Some(actor) = op.actors.first() {
        crate::checkpoint::attach(tx, actor, coverage, execution, op.outputs.keys())?;
    }
    Ok(())
}
