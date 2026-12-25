use super::{Project, QUERY_SLOTS};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tl_api::{Health, Resources};
use tl_core::{Map, Result, runtime};
use tl_pack::ArtifactReader;
use tl_repo::GitRepository;
use tl_run::{Caller, NodeCapacity};
use tl_store::{PayloadCheck, Store};
use tokio::sync::watch;

pub(super) type Inventory = Arc<dyn Fn() -> Result<Map<String, NodeCapacity>> + Send + Sync>;

impl<S> Project<S>
where
    Store<S>: ArtifactReader + Clone + Send + 'static,
{
    /// Coalesced live snapshots. No catalog operations per watcher or update.
    pub fn health(&self, caller: &Caller) -> Result<watch::Receiver<Health>> {
        self.known(caller)?;
        Ok(self.state.subscribe())
    }

    pub(super) fn local_inventory(&self, id: String, (cap, sample, _): crate::LocalLimits) -> Inventory {
        let directory = self.store_directory.clone();
        let permits = self.slots.clone();
        let slots = self.worker_limit;
        // Report free capacity in default-sized leases.
        let lease = self.budget.total() / slots.max(1);
        Arc::new(move || {
            let usage = sample(&directory, false)?;
            // The embedded pool has no heartbeat: it is seen when sampled.
            let seen = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_millis() as u64;
            let available = (permits.available_permits() / lease.max(1)).min(slots);
            Ok(Map::from([(id.clone(), cap.inventory(usage, slots, available, seen))]))
        })
    }

    /// The workers relation and resource inspection sample the same pool.
    pub fn resources(&self, caller: &Caller) -> Result<Resources> {
        self.authorize(caller)?;
        let nodes = self.inventory.as_ref().map(|inventory| inventory()).transpose()?.unwrap_or_default();
        let health = self.state.borrow().clone();
        let hosted = self.local_limits.is_none() && self.inventory.is_some();
        let query_slots = if hosted {
            nodes.len()
        } else if self.sql.is_some() {
            QUERY_SLOTS
        } else {
            0
        };
        let available_queries = if hosted {
            query_slots.saturating_sub(health.active_queries as usize)
        } else {
            self.queries.available_permits().min(query_slots)
        };
        Ok(Resources {
            recovery: None,
            execution_slots: nodes.values().map(|n| n.slots).sum(),
            available_slots: nodes.values().map(|n| n.available).sum(),
            nodes,
            health,
            query_slots,
            available_queries,
        })
    }

    /// One explicit probe. Watchers and plan admission never enter this path.
    pub async fn doctor(&self, caller: &Caller, branch: &str) -> Result<Resources>
    where
        Store<S>: PayloadCheck,
    {
        let mut state = self.resources(caller)?;
        if let Some((_, sample, _)) = &self.local_limits {
            let probe = *sample;
            let root = self.store_directory.clone();
            let node = state.nodes.values_mut().next().ok_or(tl_core::Error::PlanStale)?;
            node.usage = tokio::task::spawn_blocking(move || probe(&root, true)).await.map_err(runtime)??;
        }
        let (stalled_runs, longest_stall_ms) = self.runs.stalls()?;
        let store = self.store.clone();
        let repo = self.repository.clone();
        state.recovery = Some(
            tokio::task::spawn_blocking(move || {
                let synchronous_replication = store.replication_status()?;
                let mut repository = None;
                let (last_verified_export, protected_git_refs) =
                    store.admin().visit_protections(|mark, sha| {
                        if repository.is_none() {
                            repository = Some(GitRepository::open(&repo)?)
                        }
                        repository
                            .as_ref()
                            .unwrap()
                            .verify_protection(mark, &tl_run::GitRevision::parse(sha)?)
                    })?;
                Ok::<_, tl_core::Error>(tl_api::Recovery {
                    stalled_runs,
                    longest_stall_ms,
                    synchronous_replication,
                    last_verified_export,
                    protected_git_refs,
                })
            })
            .await
            .map_err(runtime)??,
        );
        // This read also checks the catalog owner term and current grants.
        if let Some(head) = self.store.history_page(branch, None, 1)?.pop() {
            let path = self.repository.clone();
            tokio::task::spawn_blocking(move || GitRepository::open(&path)?.verify_source(&head.git))
                .await
                .map_err(runtime)??;
        }
        self.store.check_access().await?;
        Ok(state)
    }
}
