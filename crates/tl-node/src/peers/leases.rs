//! Heartbeats report usable headroom from outstanding reservations. A dropped
//! invocation releases its claim even during worker or transport cancellation.
use super::*;
use tl_job::{Capacity, Heartbeat, JobAssignment, JobTask};

type Key = (String, Hash);
type Held = Map<Key, (Capacity, Option<Hash>)>;

#[derive(Default)]
pub(crate) struct Reservations(Mutex<Held>, tokio::sync::Notify);
pub(crate) struct Active<'a>(&'a Reservations, Key);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        if let Ok(mut held) = self.0.0.lock() {
            held.remove(&self.1);
            self.0.1.notify_waiters();
        }
    }
}

fn free(total: &Capacity, held: &Held) -> Capacity {
    let mut left = total.clone();
    for (req, _) in held.values() {
        left.cpu_millis = left.cpu_millis.saturating_sub(req.cpu_millis);
        left.ram_bytes = left.ram_bytes.saturating_sub(req.ram_bytes);
        left.disk_bytes = left.disk_bytes.saturating_sub(req.disk_bytes);
        left.gpu_millis = left.gpu_millis.saturating_sub(req.gpu_millis);
        left.vram_bytes = left.vram_bytes.saturating_sub(req.vram_bytes);
    }
    left
}

impl Cache {
    pub(crate) async fn claim(&self, total: &Capacity, job: &JobAssignment) -> Result<Active<'_>> {
        let key = (job.lease.run.clone(), job.lease.job.0.clone());
        let req = &job.resources;
        let fits = |left: &Capacity| {
            req.cpu_millis.saturating_add(1000) <= left.cpu_millis
                && req.ram_bytes.saturating_add(512 << 20) <= left.ram_bytes
                && req.disk_bytes <= left.disk_bytes
                && req.gpu_millis <= left.gpu_millis
                && req.vram_bytes <= left.vram_bytes
        };
        if !fits(total) {
            return Err(invalid("assignment exceeds node resources"));
        }
        loop {
            let changed = self.reservations.1.notified();
            {
                let mut held = self.reservations.0.lock().map_err(|_| tl_core::Error::PlanStale)?;
                if held.contains_key(&key) {
                    return Err(invalid("duplicate active lease"));
                }
                if fits(&free(total, &held)) {
                    let op = match &job.task {
                        JobTask::Execute(work) => Some(work.operation.op_hash.clone()),
                        _ => None,
                    };
                    held.insert(key.clone(), (req.clone(), op));
                    return Ok(Active(&self.reservations, key));
                }
            }
            // A closed replicated assignment on another lane can release
            // the remaining CPU and RAM without a new control round trip.
            changed.await;
        }
    }

    pub(crate) fn heartbeat(&self, total: &Capacity, node: &mut Heartbeat) -> Result<()> {
        let held = self.reservations.0.lock().map_err(|_| tl_core::Error::PlanStale)?;
        node.free = free(total, &held);
        node.warm_ops = held.values().filter_map(|(_, op)| op.clone()).collect();
        node.warm_artifacts = self.columns.lock().map_err(|_| tl_core::Error::PlanStale)?.artifacts.clone();
        Ok(())
    }

    pub(crate) fn generation(&self) -> u64 {
        self.columns.lock().unwrap().generation
    }

    pub(crate) fn remember(&self, generation: u64, table: tl_run::ArtifactId) {
        let mut columns = self.columns.lock().unwrap();
        if columns.generation == generation && columns.artifacts.len() < 512 {
            columns.artifacts.insert(table);
        }
    }
}
