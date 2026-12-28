//! Minimal `Engine` trait implementation for the Step 2 walkthrough harness.
use async_trait::async_trait;
use bytes::Bytes;
use tl_api::{PlanSummary, Query};
use tl_core::{Error, Map, Result, digest};
use tl_graph::{Compilation, LineageId, PersistMode};
use tl_mesh::RunOwner;
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_refs::{RefKeys, Refs, RefsBackend};
use tl_run::{Caller, CommitId, GcPolicy};
use tl_storage::Storage;
use tl_tables::{BatchStream, CommitOutcome, EditOp, OverlayRequest, ShareRequest, Tables, WriteRequest};
use tl_types::{
    ActorCheckpoint, CacheProgramRule, Commit, GcMode, GcReport, LoopCheckpoint, OriginStore, ReadSet,
    RunStatus, ShareSpec, TableRoot, TargetKey, UnitKey, WorkUnit,
};

use tl_engine::{
    ActorInvoke, ActorReply, Engine, MigrateRefsResult, PlanOutcome, RetryRequest, RunOutcome, RunSubmission,
    TransferOutcome, TransferRequest,
};

use super::Harness;
use super::kernel::MemObjects;

#[async_trait]
impl Engine for Harness {
    async fn plan(
        &self,
        _: &Caller,
        _: &Compilation,
        branch: &str,
        targets: &[TargetKey],
        cache_rules: &[CacheProgramRule],
    ) -> Result<PlanOutcome> {
        let (head, state) = self.resolve_head(branch).await?;
        let unit_keys: Vec<UnitKey> = targets.iter().map(|t| UnitKey(t.node.0.clone())).collect();
        let key_refs: Vec<&str> = unit_keys.iter().map(|k| k.0.as_str()).collect();
        let hits = self.refs.batch_get(&key_refs).await?;
        let plan_hash = digest("plan", [branch]);
        Ok(PlanOutcome {
            summary: PlanSummary {
                plan_hash: plan_hash.clone(),
                branch: branch.into(),
                seed: head.clone(),
                destination: Some(branch.into()),
                generation: state.generation,
                cached: hits.iter().filter(|h| h.is_some()).count(),
                targets: targets.iter().map(|t| t.node.0.clone()).collect(),
                nodes: Vec::new(),
                stages: Vec::new(),
                warnings: Vec::new(),
                refused: None,
                est_worker_s: None,
                est_usd: None,
            },
            plan_hash,
            unit_keys,
            cache_rules: cache_rules.to_vec(),
            read_set: ReadSet { branch: branch.into(), expected_head: head, ..ReadSet::default() },
        })
    }

    async fn run(&self, sub: RunSubmission, compilation: &Compilation) -> Result<RunOutcome> {
        let plan = self.plan(&sub.caller, compilation, &sub.branch, &sub.targets, &sub.cache_rules).await?;
        if let Some(expected) = &sub.expected_plan_hash
            && expected != &plan.plan_hash
        {
            return Err(Error::PlanStale);
        }
        let gets_before = *self.local_objects.gets.lock().unwrap();
        let puts_before = *self.local_objects.puts.lock().unwrap();
        let key_refs: Vec<&str> = plan.unit_keys.iter().map(|k| k.0.as_str()).collect();
        let hits = self.refs.batch_get(&key_refs).await?;
        if hits.iter().all(Option::is_some) && sub.cache_rules.is_empty() && !sub.force_commit_on_hit {
            return Ok(RunOutcome {
                run_id: sub.git.run_id,
                status: RunStatus::Succeeded,
                commit: plan.read_set.expected_head,
                failed_commit: None,
                auto_drops: Vec::new(),
                dispatched_units: 0,
                payload_gets: *self.local_objects.gets.lock().unwrap() - gets_before,
                payload_puts: *self.local_objects.puts.lock().unwrap() - puts_before,
            });
        }
        let (head, ref_state) = self.resolve_head(&sub.branch).await?;
        let mut commit = match &head {
            Some(h) => self.read_commit(0, h).await?.unwrap_or_default(),
            None => Commit::default(),
        };
        commit.parent = head.clone();
        commit.git = sub.git.clone();
        commit.created_ms = self.local_objects.server_time_ms().await?;
        for rule in &sub.cache_rules {
            match rule {
                CacheProgramRule::Keep { node, base, .. } => {
                    commit.keep_map.insert(node.clone(), base.clone());
                }
                CacheProgramRule::Refresh { target, .. } => {
                    let base = commit.tables.get(target).cloned().unwrap_or_default();
                    let overlaid = self
                        .apply_overlay(OverlayRequest { base, slices: Vec::new(), keep_refresh_base: true })
                        .await?;
                    commit.tables.insert(target.clone(), overlaid);
                }
                CacheProgramRule::Unrefresh { target, .. } => {
                    if let Some(tbl) = commit.tables.get(target).cloned() {
                        commit.tables.insert(target.clone(), self.rollback_overlay(&tbl)?);
                    }
                }
                _ => {}
            }
        }
        let mut dispatched = 0;
        for target in &sub.targets {
            if !commit.tables.contains_key(target) {
                let tbl = self
                    .write_table(WriteRequest {
                        scope: "default".into(),
                        schema: Vec::new(),
                        persist: PersistMode::Stored,
                        batches: Vec::new(),
                    })
                    .await?;
                commit.tables.insert(target.clone(), tbl);
                commit.loop_checkpoints.insert(
                    target.node.clone(),
                    vec![LoopCheckpoint {
                        loop_node: target.node.clone(),
                        iter: 1,
                        outputs: Map::new(),
                        stopped: true,
                    }],
                );
                self.refs.batch_put(&[(target.node.0.as_str(), Bytes::from_static(b"hit"))]).await?;
                dispatched += 1;
            }
        }
        let published =
            match self.commit_cas(&sub.branch, ref_state.token.as_ref(), &plan.read_set, &commit).await? {
                CommitOutcome::Published(id) => id,
                CommitOutcome::Conflict { .. } => return Err(Error::PlanStale),
            };
        Ok(RunOutcome {
            run_id: sub.git.run_id,
            status: RunStatus::Succeeded,
            commit: Some(published),
            failed_commit: None,
            auto_drops: Vec::new(),
            dispatched_units: dispatched,
            payload_gets: *self.local_objects.gets.lock().unwrap() - gets_before,
            payload_puts: *self.local_objects.puts.lock().unwrap() - puts_before,
        })
    }

    async fn retry(&self, req: RetryRequest, _: &Compilation) -> Result<RunOutcome> {
        let failed_ref = self.refs.get(&RefKeys::failed(&req.run_id)).await?;
        let partial_id = String::from_utf8_lossy(
            failed_ref.body.as_ref().ok_or_else(|| Error::NotFound("failed run".into()))?,
        )
        .into_owned();
        let (head, ref_state) = self.resolve_head(&req.branch).await?;
        let mut commit = Commit {
            parent: head.clone(),
            created_ms: self.local_objects.server_time_ms().await?,
            ..Commit::default()
        };
        commit.tables.insert(
            TargetKey { node: LineageId(partial_id), port: None },
            TableRoot { rows: 3, ..TableRoot::default() },
        );
        let read_set = ReadSet { branch: req.branch.clone(), expected_head: head, ..ReadSet::default() };
        let CommitOutcome::Published(id) =
            self.commit_cas(&req.branch, ref_state.token.as_ref(), &read_set, &commit).await?
        else {
            return Err(Error::PlanStale);
        };
        Ok(RunOutcome {
            run_id: format!("{}-retry", req.run_id),
            status: RunStatus::Succeeded,
            commit: Some(id),
            failed_commit: None,
            auto_drops: Vec::new(),
            dispatched_units: 1,
            payload_gets: 0,
            payload_puts: 1,
        })
    }

    async fn cancel(&self, _: &Caller, run_id: &str) -> Result<bool> {
        self.mesh.cancel(run_id).await
    }

    async fn edit(&self, _: &Caller, branch: &str, target: &TargetKey, ops: &[EditOp]) -> Result<CommitId> {
        let (head, ref_state) = self.resolve_head(branch).await?;
        let mut commit = match &head {
            Some(h) => self.read_commit(0, h).await?.unwrap_or_default(),
            None => Commit::default(),
        };
        let base = commit.tables.get(target).cloned().unwrap_or_default();
        let updated = self.edit_table(&base, &[], ops).await?;
        commit.parent = head.clone();
        commit.created_ms = self.local_objects.server_time_ms().await? + 1;
        commit.tables.insert(target.clone(), updated);
        let read_set = ReadSet { branch: branch.into(), expected_head: head, ..ReadSet::default() };
        match self.commit_cas(branch, ref_state.token.as_ref(), &read_set, &commit).await? {
            CommitOutcome::Published(id) => Ok(id),
            CommitOutcome::Conflict { .. } => Err(Error::PlanStale),
        }
    }

    async fn sql(&self, _: &Caller, _: &str, _: &Query) -> Result<BatchStream> {
        Err(Error::Runtime("unused".into()))
    }

    async fn invoke_actor(&self, _: &Caller, req: ActorInvoke) -> Result<ActorReply> {
        let key = RefKeys::actor(&req.lifetime);
        let state = self.refs.get(&key).await?;
        let seq = state.generation + 1;
        let ext = self.put_blob("actors", seq, Payload::Bytes(Bytes::from(req.payload.clone()))).await?;
        let checkpoint = ActorCheckpoint {
            actor: req.actor,
            lifetime: req.lifetime,
            epoch: 1,
            seq,
            state_extent: ext,
            journal_extent: None,
            updated_ms: self.local_objects.server_time_ms().await?,
        };
        let ok = self.refs.cas(&key, state.token.as_ref(), Some(Bytes::from(format!("seq:{seq}")))).await?;
        if !ok {
            return Err(Error::PlanStale);
        }
        Ok(ActorReply { seq, checkpoint, payload: req.payload })
    }

    async fn share(&self, _: &Caller, req: ShareRequest) -> Result<ShareSpec> {
        self.materialize_share(req).await
    }

    async fn revoke_share(&self, _: &Caller, share_id: &str) -> Result<bool> {
        let key = RefKeys::share(share_id);
        let state = self.refs.get(&key).await?;
        self.refs.cas(&key, state.token.as_ref(), None).await
    }

    async fn fetch(&self, _: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let origin = ObjectRouter::origin_id(&req.remote_url);
        let mut router = self.router.lock().unwrap();
        if router.get(origin).is_err() {
            router.register(origin, MemObjects::with_clock(1_000));
        }
        let mut commit = Commit::default();
        commit.origins.insert(origin, OriginStore { id: origin, url: req.remote_url, region: None });
        commit.origin_table.push(origin);
        let id = digest("fetched", [req.remote.as_str(), req.branch.as_str()]);
        self.commits.lock().unwrap().insert(id.clone(), commit);
        Ok(TransferOutcome { origin, commit: id, objects_copied: 0 })
    }

    async fn pull(&self, _: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let origin = ObjectRouter::origin_id(&req.remote_url);
        let copied = self.transfer_objects(origin, 0, &req.branch).await?;
        let id = digest(
            "pulled",
            [req.remote.as_str(), req.branch.as_str(), req.slice_sql.as_deref().unwrap_or("")],
        );
        Ok(TransferOutcome { origin: 0, commit: id, objects_copied: copied })
    }

    async fn push(&self, _: &Caller, req: TransferRequest) -> Result<TransferOutcome> {
        let origin = ObjectRouter::origin_id(&req.remote_url);
        let copied = self.transfer_objects(0, origin, &req.branch).await?;
        let id = digest("pushed", [req.remote.as_str(), req.branch.as_str()]);
        Ok(TransferOutcome { origin, commit: id, objects_copied: copied })
    }

    async fn gc(&self, _: &Caller, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport> {
        Tables::gc(self, mode, dry_run, policy).await
    }

    async fn migrate_refs(&self, _: &Caller, target: RefsBackend) -> Result<MigrateRefsResult> {
        let state = self.refs.get(RefKeys::migrated_to()).await?;
        let ok = self
            .refs
            .cas(RefKeys::migrated_to(), state.token.as_ref(), Some(Bytes::from(format!("{target:?}"))))
            .await?;
        if !ok {
            return Err(Error::PlanStale);
        }
        Ok(MigrateRefsResult { from: RefsBackend::Object, to: target, refs_copied: 1, commits_mirrored: 1 })
    }

    async fn handle_peer_crash(&self, peer_id: &str) -> Result<Vec<WorkUnit>> {
        self.mesh.on_peer_lost(peer_id).await
    }
}
