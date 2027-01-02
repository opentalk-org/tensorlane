//! The end of a run: a new commit, or a record from which a retry continues.
use bytes::Bytes;
use tl_core::{Error, Map, Result, raw_hash, runtime};
use tl_refs::RefKeys;
use tl_run::CommitId;
use tl_tables::{GitRef, encode_cbor, git_pack_keys, table_version};
use tl_types::{Commit, Completion, FailedRunRecord, ReadSet, RunStatus};

use super::compose::{Composed, same_data};
use super::record::update_ref;
use super::units::{cancelled, driver, sources};
use super::{CACHED, COMPLETED_ROWS, FAILED_NODE, LEASES, PLAN_HASH, REPLACES, Run};
use crate::RunOutcome;
use crate::access;
use crate::engine::now_ms;
use crate::plan::{SCOPE, key};
use crate::publish::Candidate;
use crate::refs::once;
use crate::rows::hex;
use crate::sql::{JobRow, Time, known, status_name};
use crate::state::completion;

/// What became of a run that did not succeed.
struct Loss {
    status: RunStatus,
    error: Option<Error>,
}

impl Run {
    pub(super) async fn execute(mut self) -> Result<RunOutcome> {
        let (engine, id, staging) = (self.engine.clone(), self.id.clone(), self.staging.clone());
        let (live, stop) = (self.live.clone(), self.stop.clone());
        let driven = self.drive().await;
        let result = match driven {
            Ok(()) if self.failed.is_empty() => self.succeed().await,
            // The units of a cancelled run fail too, and may do so before the run sees why.
            Ok(()) if *self.stop.borrow() => {
                let loss = self.lose(cancelled());
                self.fail(loss).await
            }
            Ok(()) => {
                let status = self.verdict();
                self.fail(Loss { status, error: None }).await
            }
            Err(error) => {
                let loss = self.lose(error);
                self.fail(loss).await
            }
        };
        let (status, commit) = match &result {
            Ok(outcome) => (outcome.status, outcome.commit.clone().or_else(|| outcome.failed_commit.clone())),
            Err(_) if *stop.borrow() => (RunStatus::Cancelled, None),
            Err(_) => (RunStatus::Failed, None),
        };
        live.ended(status, commit);
        engine.forget_run(&id);
        // Nothing refers to these rows any more, and the run is over whether they go now or not. The next start
        // of this machine removes what stays.
        let _left = engine.stores().discard(&staging).await;
        result
    }

    /// What to call a run with failed calls: `Partial` if others next to them succeeded, or a whole target.
    fn verdict(&self) -> RunStatus {
        let mut gaps = self.partial.iter().filter_map(|(id, node)| Some((id, node.gaps.as_ref()?)));
        if gaps.clone().any(|(_, gaps)| gaps.fatal) {
            return RunStatus::Failed;
        }
        let calls = |id| {
            let target = driver(self.prepared.plan.graph().nodes.get(id)?)?;
            Some(self.handle(&target)?.rows)
        };
        let some = gaps
            .any(|(id, gaps)| !gaps.whole && calls(id).is_some_and(|calls| (gaps.rows.len() as u64) < calls));
        let done = self.prepared.plan.targets().iter().any(|target| self.sealed(&target.node));
        if some || done { RunStatus::Partial } else { RunStatus::Failed }
    }

    /// Why a run ends without a result of its own.
    fn lose(&mut self, error: Error) -> Loss {
        if *self.stop.borrow() {
            return Loss { status: RunStatus::Cancelled, error: None };
        }
        self.log.failure(&self.id, "", &error);
        Loss { status: RunStatus::Failed, error: Some(error) }
    }

    async fn succeed(mut self) -> Result<RunOutcome> {
        let composed = match self.compose().await {
            Ok(composed) => composed,
            Err(error) => {
                let loss = self.lose(error);
                return self.fail(loss).await;
            }
        };
        let head = self.prepared.head.latest();
        let unchanged = head.id.is_some()
            && composed.views.is_none()
            && composed.meta == head.meta
            && same_data(&composed.commit, &head.commit);
        let kept = unchanged && !self.request.force;
        let published = if kept {
            // The run leaves no version of its own, so without a record nobody could tell how it ended.
            let id = head.id.clone();
            self.record(true, id.clone()).await.map(|()| id)
        } else {
            // Other branches may find the results already while this one gets its commit.
            let (entries, stores) = (self.completions(), self.engine.stores().clone());
            let (published, ()) = tokio::join!(self.publish(composed), stores.remember(&entries));
            published.map(Some)
        };
        match published {
            Ok(id) => {
                let outcome = self.outcome(RunStatus::Succeeded, id.clone(), None);
                if !kept {
                    // The version tells the same, just not as fast.
                    let _found_again = self.record(false, id.clone()).await;
                }
                // The branch has the result. An entry that stays here only grows old.
                let _left = self.presence.finish(RunStatus::Succeeded, id).await;
                Ok(outcome)
            }
            Err(error) => {
                let loss = self.lose(error);
                self.fail(loss).await
            }
        }
    }

    /// Keep the answer of a run that may be asked for again, or that nobody waits for and that left no version.
    async fn record(&self, unchanged: bool, commit: Option<CommitId>) -> Result<()> {
        let request = self.request.caller.once.as_ref().map(|once| &once.request);
        if request.is_none() && !(self.request.detach && unchanged) {
            return Ok(());
        }
        let done = once::Done { commit, name: self.prepared.name(&self.request.targets) };
        let about = (&request.cloned().unwrap_or_default(), self.request.branch.as_str());
        once::finish(&**self.engine.stores().refs(), &once::run_key(&self.id), about, &done).await
    }

    async fn publish(&mut self, composed: Composed) -> Result<CommitId> {
        self.archive().await?;
        let commit = self.store(composed, RunStatus::Succeeded).await?;
        let candidate = Candidate {
            branch: self.request.branch.clone(),
            commit,
            read_set: self.read_set()?,
            pulse: Some(self.presence.pulse.clone()),
        };
        let head = &self.prepared.head;
        let demand = self.engine.demand(Some(&self.request.caller), &candidate.branch, &head.rules()?);
        access::provenance(&candidate.branch, demand, &candidate.commit.git)?;
        let token = head.state.token.clone();
        match &head.tip {
            Some(_) => self.engine.publish_seeded(candidate, token).await,
            None => self.engine.publish(candidate, token).await,
        }
    }

    /// Every table of the branch that the run read. None of them may change before the results are published,
    /// whether the head has a proof for it or not.
    fn read_set(&self) -> Result<ReadSet> {
        let (plan, head) = (&self.prepared.plan, &self.prepared.head.commit);
        let mut reads = plan.read_set().clone();
        for (id, root) in &self.prepared.given.sources {
            reads.inputs.insert(key(id, ""), table_version(root)?);
        }
        let read = self.fresh.iter().filter_map(|id| plan.graph().nodes.get(id)).flat_map(sources);
        for target in read.filter(|target| !self.fresh.contains(&target.node)) {
            if let Some(root) = head.tables.get(&target) {
                reads.inputs.insert(target, table_version(root)?);
            }
        }
        if let Some(tip) = self.prepared.head.tip.as_ref().filter(|tip| tip.id.is_some()) {
            // The branch gets everything else that was read along with the results.
            let mut shared = Map::new();
            for (target, version) in std::mem::take(&mut reads.inputs) {
                let there = tip.commit.tables.get(&target).map(table_version).transpose()?;
                if there.as_ref() == Some(&version) {
                    shared.insert(target, version);
                }
            }
            reads.inputs = shared;
        }
        Ok(reads)
    }

    /// Store everything that a commit of this run refers to.
    async fn store(&self, composed: Composed, status: RunStatus) -> Result<Commit> {
        let Composed { mut commit, meta, views } = composed;
        let logs = self.log.tables(SCOPE, self.job_row(status)?)?;
        self.engine.describe(&mut commit, meta, views.as_ref(), logs).await?;
        Ok(commit)
    }

    /// A commit that no branch gets, with everything that a retry can use.
    async fn salvageable(&mut self, status: RunStatus) -> Result<CommitId> {
        self.checkpoint_loops().await?;
        let mut composed = self.compose().await?;
        composed.meta.nodes.extend(self.partial.iter().map(|(id, node)| (id.clone(), node.clone())));
        let commit = self.store(composed, status).await?;
        self.engine.put_commit(&commit).await
    }

    /// Let the entry of the run name what is done by now, in case this process never gets to its end.
    pub(super) async fn checkpoint(&mut self) -> Result<()> {
        if self.saved == self.fresh.len() {
            return Ok(());
        }
        let done = self.fresh.len();
        self.presence.partial_commit = Some(self.salvageable(RunStatus::Active).await?);
        self.presence.save().await?;
        self.saved = done;
        Ok(())
    }

    /// Keep what a retry can use, and end the run.
    async fn fail(mut self, loss: Loss) -> Result<RunOutcome> {
        let (entries, stores) = (self.completions(), self.engine.stores().clone());
        let saved = async {
            self.archive().await?;
            self.salvageable(loss.status).await
        };
        let id = match tokio::join!(saved, stores.remember(&entries)).0 {
            Ok(id) => id,
            Err(error) => {
                // Without a commit there is nothing to retry. What stopped the run comes first.
                let _left = self.presence.finish(loss.status, None).await;
                return Err(loss.error.unwrap_or(error));
            }
        };
        let parents = self.partial.iter().filter_map(|(id, node)| {
            let gaps = node.gaps.as_ref().filter(|gaps| !gaps.whole)?;
            Some((id.clone(), gaps.rows.clone()))
        });
        let failed = FailedRunRecord {
            run_id: self.id.clone(),
            branch: self.request.branch.clone(),
            partial_commit: id.clone(),
            auto_drops: self.presence.auto_drops.clone(),
            failed_nodes: self.failed.keys().cloned().collect(),
            failed_parents: parents.collect(),
            failed_ms: now_ms(),
        };
        let outcome = self.outcome(loss.status, None, Some(id));
        let salvaged = self.presence.salvage(&failed).await;
        // What stopped the run comes first here too.
        match loss.error {
            Some(error) => Err(error),
            None => salvaged.map(|()| outcome),
        }
    }

    /// Results of this run that other branches can use.
    fn completions(&self) -> Vec<Completion> {
        if !self.keeps_records() {
            return Vec::new();
        }
        let stages = self.prepared.plan.stages().iter().enumerate();
        let entries = stages.filter_map(|(index, stage)| {
            let node = self.results.get(&stage.node_id).filter(|_| self.fresh.contains(&stage.node_id))?;
            let key = self.prepared.plan.unit_key(index).ok().flatten().filter(|_| self.reusable(index))?;
            completion(key, node)
        });
        entries.collect()
    }

    /// Keep the source of the run, before a commit names it. A run that cannot publish does not repeat this.
    async fn archive(&mut self) -> Result<()> {
        let git = &self.request.git;
        let Some(archive) =
            self.engine.services().archive.as_ref().filter(|_| !git.git_sha.is_empty() && !self.archived)
        else {
            return Ok(());
        };
        let Some(pack) = archive.pack(git).await? else { return Ok(()) };
        let hash = hex(&raw_hash(&pack.pack));
        let objects = self.engine.stores().objects();
        let [data, index] = git_pack_keys(&hash);
        tokio::try_join!(objects.put_if_absent(&data, pack.pack), objects.put_if_absent(&index, pack.index))?;
        let entry = GitRef { git_sha: git.git_sha.clone(), pack_hashes: vec![hash] };
        let body = Bytes::from(encode_cbor(&entry)?);
        let refs = self.engine.stores().refs();
        update_ref(&**refs, &RefKeys::git(&self.id), |_| Ok(Some(body.clone()))).await?;
        self.archived = true;
        Ok(())
    }

    fn job_row(&self, status: RunStatus) -> Result<JobRow> {
        let (request, git) = (&self.request, &self.request.git);
        let mut options = request.options.clone();
        options.extend(request.cache.clone().map(|cache| ("cache".to_owned(), cache)));
        options.extend(request.from.clone().map(|from| ("from".to_owned(), from)));
        if request.replaces {
            options.insert(REPLACES.into(), "true".into());
        }
        let (plan, limit) = (&self.prepared.plan, request.max_workers);
        options.extend(limit.map(|units| ("max_workers".to_owned(), units.to_string())));
        let first = || self.failed.keys().next().map(|id| self.prepared.label(id));
        let failed = self.live.failed_node().or_else(first);
        options.insert(PLAN_HASH.into(), plan.plan_hash().clone());
        options.insert(CACHED.into(), plan.report().cached.to_string());
        options.extend(failed.map(|name| (FAILED_NODE.to_owned(), name)));
        let work = self.log.work();
        options.insert(COMPLETED_ROWS.into(), work.rows.to_string());
        options.insert(LEASES.into(), work.calls.to_string());
        options.insert("branch".into(), request.branch.clone());
        options.insert("principal".into(), request.caller.principal.clone());
        Ok(JobRow {
            id: self.id.clone(),
            name: self.prepared.name(&request.targets),
            status: status_name(status).into(),
            submitted: Time(self.submitted_ms),
            started: Some(Time(self.submitted_ms)),
            finished: Some(Time(now_ms())),
            parent_job: request.parent_job.clone(),
            git_sha: known(&git.git_sha),
            base_git_sha: git.base_git_sha.clone(),
            dirty_worktree: git.dirty_worktree,
            run_message: known(&git.run_message),
            targets: serde_json::to_string(&request.targets).map_err(runtime)?,
            options: serde_json::to_string(&options).map_err(runtime)?,
            ..JobRow::default()
        })
    }
}
