//! A lost producer's lease can move to a replacement node only while
//! nothing outside the owner has observed its output.
use crate::assignment::*;

impl<S> JobAccess<S> {
    /// Reopen the grant for a replacement node after its producer was lost.
    /// Only an isolated dense writer qualifies: no subscriber, peer, journal,
    /// loop, bundle or retained rows can have observed the lost prefix. Blocks
    /// it uploaded stay unreferenced under the run's pending protection.
    pub fn rewind(&self) -> Result<bool> {
        if !self.isolated()
            || self.write.is_transient()
            || self.journal.is_some()
            || self.bundle.is_some()
            || self.refresh.is_some()
            || self.retained_rows().is_some()
            // A recorded receipt means the lost attempt already sealed it.
            || self.write.live(&self.store).is_err()
        {
            return Ok(false);
        }
        let mut state = self.state.lock().map_err(|_| Error::PlanStale)?;
        let open = matches!(*state, State::Open | State::Writing);
        if open {
            *state = State::Open;
        }
        Ok(open)
    }
}
