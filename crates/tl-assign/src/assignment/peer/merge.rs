//! A consumer may already have subscribed to a different open producer.
use crate::assignment::peer::*;

impl JobBase<'static> {
    /// Combine disjoint subscriptions to the same operation in one run.
    pub fn merge_peers(self, other: Self) -> Result<Self> {
        let (Self::Peer(mut a, None), Self::Peer(b, None)) = (self, other) else {
            return Err(Error::PlanStale);
        };
        if !Arc::ptr_eq(&a.owner, &b.owner)
            || a.run != b.run
            || a.child != b.child
            || a.operation != b.operation
            || a.inputs != b.inputs
            || b.parents.iter().any(|id| a.parents.binary_search(id).is_ok())
        {
            return Err(Error::PlanStale);
        }
        // Each slot has exactly one assigned producer. Disjoint producers
        // therefore also imply disjoint field and reader names.
        a.temporary |= b.temporary;
        a.parents.extend(b.parents);
        a.parents.sort_unstable();
        a.readers.extend(b.readers);
        a.remote.extend(b.remote);
        a.arrival.extend(b.arrival);
        a.fields.extend(b.fields);
        a.writers.extend(b.writers);
        a.parent_root = a.parent_root.or(b.parent_root);
        a.cuts = a.cuts.or(b.cuts);
        a.parent_transient = a.parent_transient.or(b.parent_transient);
        Ok(Self::Peer(a, None))
    }
}

impl JobGrant {
    /// Resolve the exact producer set after all its units were accepted.
    /// The provisional receipt remains bound to its original lease.
    pub fn bind_parents(
        &mut self,
        producers: &[tl_graph::NodeId],
        dependencies: &str,
        open: &UnitKey,
        closed: &UnitKey,
    ) -> Result<()> {
        let Some((id, snapshot)) = &mut self.parent else {
            return Err(Error::PlanStale);
        };
        if id.as_slice() != producers || dependencies.is_empty() || snapshot.is_some() || &self.unit != open {
            return Err(Error::PlanStale);
        }
        self.unit.clone_from(closed);
        *snapshot = Some(dependencies.to_owned());
        Ok(())
    }
}
