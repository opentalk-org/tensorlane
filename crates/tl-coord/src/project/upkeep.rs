//! The daily cleanup of a store whose GC policy has `auto`. The owner calls
//! this now and then while it runs; the catalog says when one is due.
use super::Project;
use super::run::ADMISSIONS;
use tl_core::{Error, Result};
use tl_pack::ArtifactReader;
use tl_run::Caller;
use tl_store::{References, Retirement, Store, StreamingStore};

impl<S> Project<S>
where
    Store<S>: ArtifactReader + References + Retirement + StreamingStore + Clone + Send + 'static,
{
    /// Run `tl gc` under the stored policy if it is due at `now`. A cleanup
    /// needs the store to itself: it stays due while a run is active, and one
    /// that a run, query or edit interrupts goes on later. Its failure is
    /// kept in the schedule for the Workbench and tried again.
    pub async fn clean_if_due(&self, now: u64) -> Result<bool> {
        let Some(schedule) = self.store.collector().schedule()?.filter(|s| s.due(now)) else {
            return Ok(false);
        };
        if self.cleanup.is_none() || self.admissions.available_permits() < ADMISSIONS {
            return Ok(false);
        }
        let caller = Caller::unlimited("daily cleanup", self.store().clone());
        let request = tl_api::Maintenance::Gc(tl_api::Gc { branch: "main".into(), ..Default::default() });
        let mut changes = self.maintain(&caller, request, Some(now)).await?;
        let mut error = None;
        while let Some(change) = changes.recv().await {
            error = error.or(change.err());
        }
        let busy =
            self.admissions.available_permits() < ADMISSIONS || self.state.borrow().active_queries != 0;
        let next = match error {
            Some(Error::PlanStale) => schedule.yielded(now),
            Some(_) if busy => schedule.yielded(now),
            error => schedule.after(now, error.map(|e| e.to_string())),
        };
        self.store.collector().reschedule(&schedule, &next)?;
        Ok(true)
    }
}
