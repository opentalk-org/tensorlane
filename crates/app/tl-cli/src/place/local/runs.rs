//! Runs over the checkout, in this process.
use std::time::Duration;

use futures_util::{StreamExt, stream, stream::BoxStream};
use tl_api::{PlanSummary, RunInfo, Target, Trial};
use tl_core::{Error, Result, invalid};
use tl_engine::{
    EditOp, EditSource, Engine, RetryRequest, RunDetails, RunOptions, RunOutcome, RunSubmission,
};
use tl_types::RunStatus;
use tokio::time::sleep;

use super::{Local, PAUSES, stop::Stop};
use crate::{
    place::{Again, Order},
    settings::Branch,
    source::{Captured, Frozen, Selection, blocking},
};

/// What to run, and how to call it.
struct Asked {
    selection: Selection,
    options: RunOptions,
    message: String,
    expected_plan_hash: Option<String>,
}

impl Local {
    /// What every engine can do. The methods of its own type would come first otherwise, and most are private.
    pub(super) fn engine(&self) -> &dyn Engine {
        &*self.opened.engine
    }

    async fn checkout(&self, locked: bool) -> Result<Frozen> {
        let root = self.project.root.clone();
        blocking(move || Frozen::checkout(&root, locked)).await
    }

    pub(super) async fn plan(&self, order: Order) -> Result<PlanSummary> {
        let frozen = self.checkout(order.locked).await?;
        let Selection { targets, branch, cache } = frozen.select(&order.target, order.cache)?;
        let branch = self.branch.or(branch.as_deref());
        let (engine, code) = (&self.opened.engine, &frozen.compilation);
        let (cache, from) = (cache.as_deref(), order.from.as_deref());
        Ok(engine.plan_with_from(&self.caller, code, &branch, &targets, cache, from).await?.summary)
    }

    /// What is known about a run that was admitted here.
    async fn outcome(&self, outcome: RunOutcome, branch: &str, plan_hash: Option<String>) -> Result<RunInfo> {
        let RunOutcome { run_id, status, commit, failed_commit, .. } = outcome;
        let known = match status {
            // It has written nothing that would say more.
            RunStatus::Active | RunStatus::Cancelling => None,
            _ => self.engine().run_info(&self.caller, branch, Some(&run_id)).await?,
        };
        let details = || RunDetails::new(run_id, branch, status, commit.or(failed_commit));
        let mut info = known.unwrap_or_else(details).info;
        if let Some(hash) = plan_hash {
            info.plan_hash = hash;
        }
        Ok(info)
    }

    pub(super) async fn run(&self, order: Order, detach: bool) -> Result<RunInfo> {
        let ran = self.run_until(order, detach, &mut Stop::new()?).await?;
        Ok(ran.unwrap_or_else(|| self.unstarted()))
    }

    /// What there is to tell when Ctrl-C comes before any run.
    pub(super) fn unstarted(&self) -> RunInfo {
        let run = uuid::Uuid::now_v7().simple().to_string();
        RunDetails::new(run, &self.at(), RunStatus::Cancelled, None).info
    }

    /// `None` if Ctrl-C came before the run could start.
    pub(super) async fn run_until(
        &self,
        order: Order,
        detach: bool,
        stop: &mut Stop,
    ) -> Result<Option<RunInfo>> {
        let Order { target, cache, from, try_rows, message, expected_plan_hash, locked, .. } = order;
        // A try is not for these, whose tables somebody may not have in mind.
        if try_rows.is_some() && !matches!(&target, Target::File { names, .. } if !names.is_empty()) {
            return Err(invalid("--try needs file.tlane:table targets"));
        }
        let trial = try_rows.map(|rows| Trial { rows, into: self.branch.named.clone() });
        let Some(frozen) = stop.unless(self.checkout(locked)).await.transpose()? else { return Ok(None) };
        let selection = frozen.select(&target, cache)?;
        let options = RunOptions { from, trial };
        self.submit(frozen, Asked { selection, options, message, expected_plan_hash }, detach, stop).await
    }

    /// Fill tables of a new store.
    pub(crate) async fn seed(&self, inputs: &[(EditSource, Vec<EditOp>)]) -> Result<()> {
        for (source, rows) in inputs {
            self.engine().edit(&self.caller, &self.at(), source, rows).await?;
        }
        Ok(())
    }

    async fn submit(
        &self,
        frozen: Frozen,
        asked: Asked,
        detach: bool,
        stop: &mut Stop,
    ) -> Result<Option<RunInfo>> {
        let Asked { selection, options, message, expected_plan_hash } = asked;
        let Selection { targets, branch, cache } = selection;
        // The branch that is named with a try is where its results go, not what it tries.
        let (branch, into) = match &options.trial {
            Some(trial) => {
                let tried = Branch { named: None, ..self.branch.clone() }.or(None);
                let into = trial.into.clone().unwrap_or_else(|| Trial::branch(&tried));
                (tried, into)
            }
            None => {
                let branch = self.branch.or(branch.as_deref());
                (branch.clone(), branch)
            }
        };
        let secrets = stop.unless(self.host.grants(&self.project, frozen.secrets())).await.transpose()?;
        let Some(secrets) = secrets else { return Ok(None) };
        let run = uuid::Uuid::now_v7().simple().to_string();
        let id = run.clone();
        let (source, compilation) = blocking(move || frozen.capture(id, message)).await?;
        // Capturing leaves something behind, so it is never given up halfway.
        if stop.within(Duration::ZERO).await {
            return blocking(move || source.release()).await.map(|()| None);
        }
        let submission = RunSubmission {
            caller: self.caller.clone(),
            branch,
            targets,
            git: source.git.clone(),
            cache,
            expected_plan_hash: expected_plan_hash.clone(),
            detach,
            force_commit_on_hit: false,
            secrets,
        };
        let work = self.engine().run_with(submission, options, &compilation);
        match self.interruptible(&run, work, stop).await {
            Ok(outcome) => self.outcome(outcome, &into, expected_plan_hash).await.map(Some),
            Err(error) => {
                // What the run failed with is what matters. The source only takes space.
                if let Err(kept) = self.forget(&run, &into, source).await {
                    eprintln!("warning: the source of run {run} stays: {kept}");
                }
                Err(error)
            }
        }
    }

    /// Release the source of a refused run, which left no record that names it.
    async fn forget(&self, run: &str, branch: &str, source: Captured) -> Result<()> {
        match self.engine().run_info(&self.caller, branch, Some(run)).await? {
            Some(_) => Ok(()),
            None => blocking(move || source.release()).await,
        }
    }

    /// Ctrl-C stops a run that lives in this process, and waits until its workers have stopped.
    async fn interruptible(
        &self,
        run: &str,
        work: impl Future<Output = Result<RunOutcome>>,
        stop: &mut Stop,
    ) -> Result<RunOutcome> {
        tokio::pin!(work);
        if let Some(done) = stop.unless(&mut work).await {
            return done;
        }
        // Nothing can cancel a run before it is on record, so ask until it is or the work ends without one.
        let cancelled = async {
            let mut pause = PAUSES.0;
            loop {
                match self.engine().cancel(&self.caller, run).await {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(error) => eprintln!("warning: cannot cancel run {run} yet: {error}"),
                }
                sleep(pause).await;
                pause = (pause * 2).min(PAUSES.1);
            }
        };
        tokio::select! {
            done = &mut work => return done,
            () = cancelled => {}
        }
        work.await
    }

    pub(super) async fn retry(&self, again: Again) -> Result<RunInfo> {
        let Again { run, only_errors, filter, workers } = again;
        let workers = workers.map(|most| most.get() as usize);
        let (engine, branch) = (self.engine(), self.branch.or(None));
        let failed = match &run {
            Some(run) => {
                let known = engine.run_info(&self.caller, &branch, Some(run)).await?;
                let ended = [RunStatus::Failed, RunStatus::Partial, RunStatus::Cancelled];
                let known = known.filter(|known| ended.contains(&known.status));
                known.map(|known| (known.info.progress.run, known.info.git_sha))
            }
            None => {
                let latest = engine.failures(&self.caller, &branch, "", None, 1).await?.latest;
                latest.map(|latest| (latest.run_id, latest.git_sha))
            }
        };
        let (of, sha) =
            failed.ok_or_else(|| Error::NotFound(format!("no failed run to repeat on {branch}")))?;
        let root = self.project.root.clone();
        let frozen = blocking(move || match sha.as_str() {
            "" => Frozen::checkout(&root, false),
            sha => Frozen::archived(&root, sha),
        });
        let frozen = frozen.await?;
        let secrets = self.host.grants(&self.project, frozen.secrets()).await?;
        let id = uuid::Uuid::now_v7().simple().to_string();
        let request = RetryRequest {
            caller: self.caller.clone(),
            branch: branch.clone(),
            run_id: of.clone(),
            only_errors,
            filter,
            new_run: Some(id.clone()),
            secrets,
        };
        let work = self.opened.engine.retry_with(request, workers, &frozen.compilation);
        let outcome = self.interruptible(&id, work, &mut Stop::new()?).await?;
        Ok(RunInfo { retry_of: Some(of), ..self.outcome(outcome, &branch, None).await? })
    }

    pub(super) async fn run_info(&self, branch: &str, run: Option<&str>) -> Result<RunInfo> {
        let found = self.engine().run_info(&self.caller, branch, run).await?;
        let missing = || match run {
            Some(run) => Error::NotFound(format!("no run {run} on {branch}")),
            None => Error::NotFound(format!("{branch} has no runs")),
        };
        Ok(found.ok_or_else(missing)?.info)
    }

    pub(super) fn states(&self, info: &RunInfo) -> BoxStream<'static, Result<RunInfo>> {
        let known = (!info.progress.state.terminal()).then_some(info.progress.sequence);
        let first = (self.clone(), info.branch.clone(), info.progress.run.clone(), known);
        let next = |(local, branch, run, known): (Self, String, String, Option<u64>)| async move {
            let Some(known) = known else { return Ok(None) };
            let mut pause = PAUSES.0;
            loop {
                let info = local.run_info(&branch, Some(&run)).await?;
                let sequence = info.progress.sequence;
                if sequence > known {
                    let known = (!info.progress.state.terminal()).then_some(sequence);
                    return Ok(Some((info, (local, branch, run, known))));
                }
                sleep(pause).await;
                pause = (pause * 2).min(PAUSES.1);
            }
        };
        stream::try_unfold(first, next).boxed()
    }
}
