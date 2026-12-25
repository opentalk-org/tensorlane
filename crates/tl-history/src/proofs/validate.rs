//! Resolve state only while checking the predecessor certificate. The
//! journal and physical location are authenticated in the same snapshot.
use crate::{
    checkpoint::{actor_coverage, feedback::Barrier},
    proofs::{Certificate, bind_original},
};
use tl_core::{Error, Hash, Map, Result};
use tl_db::{Relation, Transaction};
use tl_graph::{ActorId, NodeId, PortId};
use tl_owner::Fence;
use tl_pack::Location;
use tl_stream::Checkpoint;
use tl_table::{bundle_coverage, table_coverage};

type State = Option<(Checkpoint, Location)>;

pub(crate) fn actor_checkpoint(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    key: &str,
    actor: &ActorId,
) -> Result<State> {
    if let Some(state) = crate::reads::offline::actors::imported(tx, id, key, actor)? {
        return Ok(state);
    }
    let (saved, state) = checked(tx, f, id, key, Some(actor))?;
    // Dropped rows take the state with them. A temporary call never stored
    // its rows, and its state stays for the calls that continue from it.
    if saved.proof.available.is_empty() && !saved.transient {
        return Err(Error::PlanStale);
    }
    Ok(state)
}

fn checked(
    tx: &dyn Transaction,
    f: &Fence,
    id: &NodeId,
    key: &str,
    actor: Option<&ActorId>,
) -> Result<(Certificate, State)> {
    let mut saved: Certificate =
        tx.get(Relation::Proof, key)?.ok_or_else(|| Error::VersionGone("missing completion".into()))?;
    let proof = &mut saved.proof;
    if saved.node != *id
        || saved.inputs.is_some() != saved.parents.is_some()
        || proof.execution != *key
        || !proof.sealed()
    {
        return Err(Error::PlanStale);
    }
    // A dense certificate already carries every input to its coverage
    // summary. Verify it directly without an extra lookup per operation.
    let mut expected = table_coverage(proof.coverage.scopes, &proof.ports)?;
    if saved.producer.is_none() && saved.original.is_some() != proof.overrides {
        return Err(Error::PlanStale);
    }
    if let Some(trace) = &proof.coverage.ready {
        if saved.original.is_some()
            || trace.is_empty()
            || proof.ports.len() != 1
            || !proof.ports.contains_key("")
        {
            return Err(Error::PlanStale);
        }
        expected = tl_table::delivered_coverage(expected, Some(trace.clone()));
    }
    let bound = |coverage| bind_original(coverage, &proof.ports, saved.original.as_ref());
    let state = if expected.order == proof.coverage.order {
        if actor.is_some() || bound(expected)? != proof.coverage {
            return Err(Error::PlanStale);
        }
        None
    } else {
        // Authenticate the order digest before following a directory.
        let order = &proof.coverage.order;
        if saved.inputs.is_none() {
            return Err(Error::PlanStale);
        }
        let validate_offsets = |key: &str| -> Result<()> {
            let offsets: Map<PortId, Hash> = tl_owner::load_page(tx, key)?;
            if offsets.keys().ne(proof.ports.keys()) || offsets.values().any(String::is_empty) {
                return Err(Error::PlanStale);
            }
            Ok(())
        };
        let mut transitions = expected.clone();
        transitions.routes = proof.coverage.routes.clone();
        if saved.original.is_none() && actor_coverage(transitions, order.clone()) == proof.coverage {
            let record: Checkpoint = tl_owner::load_page(tx, order)?;
            let location = crate::checkpoint::verify(&record, tx, expected.scopes)?;
            // A single anonymous port can still be a grouped operation
            // or an expansion. Multiple ports always require offsets.
            let multiple = proof.ports.len() > 1;
            // The plan has checked that both calls use one declaration. Under
            // KEEP an older version of its class can have written the state.
            if actor.is_some() && !record.restorable()
                || multiple == proof.ports.contains_key("")
                || multiple && record.offsets.is_none()
                || proof.coverage.routes.is_some() != (multiple && !proof.ports.contains_key("0"))
            {
                return Err(Error::PlanStale);
            }
            if let Some(key) = &record.offsets {
                validate_offsets(key)?;
            }
            actor.map(|_| (record, location))
        } else if saved.original.is_none()
            && crate::checkpoint::feedback::barrier_coverage(expected.clone(), order.clone())
                == proof.coverage
        {
            Barrier::verify(tx, &proof.coverage, actor)?.1
        } else {
            if actor.is_some()
                || bound(bundle_coverage(expected, order.clone(), proof.coverage.routes.clone())?)?
                    != proof.coverage
            {
                return Err(Error::PlanStale);
            }
            validate_offsets(order)?;
            None
        }
    };
    let transient = proof.available.is_empty();
    for (port, root) in &proof.ports {
        if tl_owner::is_lost(tx, &root.content)?
            || tx.lookup(Relation::Evicted, &tl_owner::port_id(key, port))?.is_some()
        {
            proof.available.remove(port);
        }
    }
    proof.checked_epoch = f.epoch();
    saved.transient = transient;
    Ok((saved, state))
}

impl Certificate {
    pub fn by_execution(tx: &dyn Transaction, f: &Fence, id: &NodeId, key: &str) -> Result<Certificate> {
        Ok(checked(tx, f, id, key, None)?.0)
    }
}
