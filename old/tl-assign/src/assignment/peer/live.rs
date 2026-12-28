//! Two co-resident joined leases rendezvous using a one-use edge identifier.
//! The owner names the edge, the worker's pipe registry pairs its ends.
use crate::assignment::peer::*;
use tl_stream::FeedLink;

impl JobBase<'_> {
    pub fn live_pipe(&self) -> Result<()> {
        let JobBase::Peer(peer, _) = self else { return Err(Error::PlanStale) };
        let (_, source) = peer.remote.values().next().ok_or(Error::PlanStale)?;
        if peer.remote.values().any(|(_, p)| !Arc::ptr_eq(source, p)) {
            return Err(Error::PlanStale);
        }
        let mut state = source.lock().map_err(|_| Error::PlanStale)?;
        if state.pipe.is_some() {
            return Err(Error::PlanStale);
        }
        state.pipe = Some(FeedLink {
            id: uuid::Uuid::new_v4().simple().to_string(),
            columns: peer.remote.iter().map(|(slot, (i, _))| (slot.clone(), *i)).collect(),
        });
        Ok(())
    }
}

impl LiveInputs {
    pub(crate) fn live_pipe(&self) -> bool {
        self.remote.values().any(|(_, pages)| pages.lock().is_ok_and(|state| state.pipe.is_some()))
    }
}
