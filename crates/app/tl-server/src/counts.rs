//! What this process counts of a project since it started. Each replica counts by itself.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};

use futures::TryStreamExt;
use tl_api::{Reply, TelemetryReport};
use tl_run::{Caller, RunId};

use crate::server::Server;
use crate::source::Project;

/// Runs that are remembered, so that a request which is sent again counts nothing twice.
const RUNS: usize = 1024;

/// Something that goes on for as long as this exists.
pub struct Ongoing {
    /// Counted by whoever holds the other reference.
    _counted: Arc<()>,
}

/// Has one reference more than there are things that go on.
#[derive(Default)]
struct Gauge(Arc<()>);

impl Gauge {
    fn enter(&self) -> Ongoing {
        Ongoing { _counted: self.0.clone() }
    }

    fn now(&self) -> u64 {
        Arc::strong_count(&self.0).saturating_sub(1) as u64
    }
}

#[derive(Default)]
pub(crate) struct Counts {
    queries: Gauge,
    /// Files and objects that clients send.
    uploads: Gauge,
    /// Operations that runs found done, and units that they had to compute.
    hits: AtomicU64,
    misses: AtomicU64,
    /// The last runs that were counted.
    runs: Mutex<VecDeque<RunId>>,
    /// Bytes that collections deleted.
    freed: AtomicU64,
}

fn add(count: &AtomicU64, more: u64) {
    // The closure always has a new value.
    let _before = count.try_update(Relaxed, Relaxed, |now| Some(now.saturating_add(more)));
}

impl Counts {
    pub fn upload(&self) -> Ongoing {
        self.uploads.enter()
    }

    pub fn query(&self) -> Ongoing {
        self.queries.enter()
    }

    pub fn queries(&self) -> u32 {
        u32::try_from(self.queries.now()).unwrap_or(u32::MAX)
    }

    pub fn free(&self, bytes: u64) {
        add(&self.freed, bytes);
    }

    /// Whether this run is a new one here.
    fn first(&self, run: &RunId) -> bool {
        let mut runs = self.runs.lock().unwrap_or_else(PoisonError::into_inner);
        if runs.contains(run) {
            return false;
        }
        if runs.len() == RUNS {
            runs.pop_front();
        }
        runs.push_back(run.clone());
        true
    }

    /// Count the operations that a run found done, and the units that it computed.
    pub fn ran(&self, run: &RunId, hits: u64, misses: u64) {
        if self.first(run) {
            self.add(hits, misses);
        }
    }

    fn add(&self, hits: u64, misses: u64) {
        add(&self.hits, hits);
        add(&self.misses, misses);
    }

    /// Count what a run computes once it is over.
    pub fn watch(self: &Arc<Self>, project: Arc<Project>, caller: Caller, branch: String, run: RunId) {
        if !self.first(&run) {
            return;
        }
        let counts = self.clone();
        tokio::spawn(async move {
            let Ok(Some(states)) = project.engine.subscribe_run(&caller, &branch, &run).await else { return };
            let last = states.try_fold(None, |_, state| async move { Ok(Some(state)) }).await;
            if let Ok(Some(last)) = last {
                counts.add(last.info.cached as u64, last.info.leases);
            }
        });
    }
}

impl Server {
    pub(crate) fn counts(&self, project: &str) -> Option<Arc<Counts>> {
        self.projects.get(project).map(|kept| kept.counts.clone())
    }

    /// Count a query that another protocol of this process runs, until the result is dropped.
    pub fn query(&self, project: &str) -> Option<Ongoing> {
        self.counts(project).map(|counts| counts.query())
    }

    /// Add what only the server knows to a report of its host.
    pub fn measure(&self, project: &str, report: &mut TelemetryReport) {
        let Some(counts) = self.counts(project) else { return };
        report.active_queries = counts.queries();
        (report.cache_hits, report.cache_misses) = (counts.hits.load(Relaxed), counts.misses.load(Relaxed));
        report.gc_reclaimed_bytes = counts.freed.load(Relaxed);
        report.pending_uploads = counts.uploads.now();
    }

    pub(crate) fn complete(&self, project: &str, replies: &mut [Reply]) {
        for reply in replies {
            match reply {
                Reply::Telemetry(report) => self.measure(project, report),
                Reply::Resources(resources) => {
                    let open = self.counts(project).map_or(0, |counts| counts.queries());
                    resources.health.active_queries = open;
                    resources.available_queries =
                        resources.query_slots.saturating_sub(usize::try_from(open).unwrap_or(usize::MAX));
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_what_goes_on_counts() {
        let counts = Counts::default();
        let (first, second) = (counts.query(), counts.query());
        assert_eq!(counts.queries(), 2);
        drop(first);
        assert_eq!(counts.queries(), 1);
        drop(second);
        assert_eq!((counts.queries(), counts.uploads.now()), (0, 0));
    }

    #[test]
    fn a_run_counts_once_and_no_count_starts_over() {
        let counts = Counts::default();
        let now = |counts: &Counts| (counts.hits.load(Relaxed), counts.misses.load(Relaxed));
        counts.ran(&"a".into(), 2, 3);
        counts.ran(&"a".into(), 2, 3);
        assert_eq!(now(&counts), (2, 3));
        counts.ran(&"b".into(), u64::MAX, 1);
        assert_eq!(now(&counts), (u64::MAX, 4));
        (0..RUNS * 2).for_each(|run| counts.ran(&run.to_string(), 0, 0));
        assert_eq!(counts.runs.lock().unwrap().len(), RUNS);
    }
}
