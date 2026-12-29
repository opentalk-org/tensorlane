//! The loop of a continuous run.
use std::time::Duration;

use futures::TryStreamExt;
use tl_api::{Operation, Permission, Plan, Run, RunInfo, RunState, Source};
use tl_core::{Error, Result, runtime};
use tl_run::{Caller, CommitId, RunId};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout};

use super::super::Task;
use super::super::launch::Order;
use super::super::observe::PAUSES;

/// How often a run is asked to stop when that fails.
const ATTEMPTS: usize = 6;

/// What to repeat.
pub(super) struct Goal {
    /// The name of the continuous run itself.
    pub run: RunId,
    pub caller: Caller,
    pub plan: Plan<Source>,
    pub message: String,
    pub debounce: Duration,
    pub idle: Option<Duration>,
}

/// Wait, and say whether the run was stopped meanwhile.
async fn stopped(stop: &mut watch::Receiver<bool>, wait: Duration) -> bool {
    timeout(wait, stop.wait_for(|stop| *stop)).await.is_ok()
}

pub(super) fn note(state: &watch::Sender<RunInfo>, change: impl FnOnce(&mut RunInfo)) {
    state.send_modify(|info| {
        change(info);
        info.progress.sequence += 1;
    });
}

/// Say what is wrong now, or that nothing is.
fn trouble(state: &watch::Sender<RunInfo>, error: Option<Error>) {
    if state.borrow().error != error {
        note(state, |info| info.error = error);
    }
}

/// The result of `work`, or `None` once the run is stopped, which then ends the work.
async fn unless_stopped<T>(stop: &mut watch::Receiver<bool>, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        // Without the guard that `wait_for` returns, which cannot stay across an await.
        () = async { drop(stop.wait_for(|stop| *stop).await) } => None,
        done = work => Some(done),
    }
}

fn revoked() -> Error {
    Error::PermissionDenied("the token of this run was revoked, or no longer allows it".into())
}

impl Task {
    /// Whoever started a run, with what they may do now, or `None` if they could no longer start it.
    async fn welcome(&self, goal: &Goal) -> Result<Option<Caller>> {
        // One without a token comes from this machine, which is checked with each request.
        if goal.caller.principal == "visitor" {
            return Ok(Some(goal.caller.clone()));
        }
        let Some(access) = self.server.registry.current(&goal.caller.store, &goal.caller.principal).await?
        else {
            return Ok(None);
        };
        let run = Run {
            plan: goal.plan.clone(),
            expected_plan_hash: None,
            message: String::new(),
            detach: true,
            trial: None,
        };
        let allowed = access.allows(&Operation::Run(Box::new(run))).is_ok();
        Ok(allowed.then(|| Caller { scope: access.scope().into(), ..goal.caller.clone() }))
    }

    /// What a run would do now, with the rights that its owner has now. `None` if they have none any more.
    async fn prepare(&self, goal: &Goal) -> Result<Option<(String, bool, Order)>> {
        let Some(caller) = self.welcome(goal).await? else { return Ok(None) };
        let order = self.order(&caller, goal.plan.clone(), Permission::Run).await?;
        // The code may name other targets by now, and even the plan says something about them.
        self.server.continuous.reaches(&goal.run, &order);
        let plan = self.outlook(&order).await?;
        Ok(Some((plan.plan_hash, plan.stages.is_empty(), order)))
    }

    /// Start the run that was planned, unless something changed since. The work of the engine goes on without
    /// this, so nothing may drop it before the run has a name with which to cancel it.
    async fn begin(
        &self,
        goal: &Goal,
        hash: &str,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Option<(Caller, RunInfo)>> {
        let checked = async {
            let (now, _, order) = self.prepare(goal).await?.ok_or_else(revoked)?;
            if now != hash {
                return Err(Error::PlanStale);
            }
            // Planning takes a while, so ask again who this is.
            let caller = self.welcome(goal).await?.ok_or_else(revoked)?;
            // The order was checked with other rights. It is planned anew with these.
            if order.asked != caller.scope { Err(Error::PlanStale) } else { Ok(order) }
        };
        let Some(order) = unless_stopped(stop, checked).await else { return Ok(None) };
        let order = order?;
        let caller = order.caller.clone();
        let run = self.start(order, goal.message.clone(), Some(hash.to_owned()), None).await?;
        Ok(Some((caller, run)))
    }

    /// Run whenever there is something to do. Returns how it ended.
    pub(super) async fn repeat(
        &self,
        goal: &Goal,
        state: &watch::Sender<RunInfo>,
        mut stop: watch::Receiver<bool>,
    ) -> RunState {
        let (mut pause, mut busy) = (Duration::ZERO, Instant::now());
        let (mut failed, mut last) = (None::<String>, None::<CommitId>);
        loop {
            if stopped(&mut stop, pause).await {
                return RunState::Cancelled;
            }
            pause = (pause * 2).clamp(PAUSES.0, PAUSES.1);
            if goal.idle.is_some_and(|idle| busy.elapsed() >= idle) {
                return last.map_or(RunState::Cancelled, RunState::Succeeded);
            }
            let Some(planned) = unless_stopped(&mut stop, self.prepare(goal)).await else {
                return RunState::Cancelled;
            };
            let hash = match planned {
                Ok(None) => {
                    trouble(state, Some(revoked()));
                    return RunState::Cancelled;
                }
                Ok(Some((_, true, _))) => {
                    trouble(state, None);
                    continue;
                }
                // The same work would fail again.
                Ok(Some((hash, ..))) if failed.as_ref() == Some(&hash) => continue,
                Ok(Some((hash, ..))) => hash,
                // Broken code is no end: the next change may repair it.
                Err(error) => {
                    trouble(state, Some(error));
                    continue;
                }
            };
            // Changes often come together, so wait until there are no more.
            if stopped(&mut stop, goal.debounce).await {
                return RunState::Cancelled;
            }
            let ended = match self.begin(goal, &hash, &mut stop).await {
                Ok(Some((caller, run))) => self.follow_to_end(&caller, run, &mut stop).await,
                Ok(None) => Ok(None),
                Err(error) => Err(error),
            };
            (busy, pause) = (Instant::now(), PAUSES.0);
            match ended {
                Ok(None) => return RunState::Cancelled,
                Ok(Some(run)) => {
                    let done = match &run.progress.state {
                        RunState::Succeeded(commit) | RunState::Partial(commit) => Some(commit.clone()),
                        _ => None,
                    };
                    let whole = matches!(run.progress.state, RunState::Succeeded(_));
                    failed = (!whole).then_some(hash);
                    last = done.or(last);
                    let why = format!("run {} did not succeed", run.progress.run);
                    note(state, |info| {
                        info.progress.completed_rows += run.progress.completed_rows;
                        info.progress.failed_rows += run.progress.failed_rows;
                        info.leases += run.leases;
                        info.failed_commit = run.failed_commit;
                        info.git_sha = run.git_sha;
                        info.plan_hash = run.plan_hash;
                        info.error = (!whole).then(|| run.error.unwrap_or_else(|| runtime(why)));
                    });
                }
                // Something changed again.
                Err(Error::PlanStale) => {}
                Err(error) => {
                    failed = Some(hash);
                    trouble(state, Some(error));
                    // A run that cannot be stopped must not get company.
                    if *stop.borrow() {
                        return RunState::Cancelled;
                    }
                }
            }
        }
    }

    /// The last state of a run, or `None` if it was stopped together with the continuous one. A run that nobody
    /// can follow is stopped as well, because nobody would know of it.
    async fn follow_to_end(
        &self,
        caller: &Caller,
        run: RunInfo,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Option<RunInfo>> {
        let id = run.progress.run.clone();
        if run.progress.state.terminal() {
            return Ok(Some(run));
        }
        let states = self.states(caller, run.branch.clone(), id.clone(), Some(run.progress.sequence));
        let last = states.try_fold(run, |_, now| async { Ok(now) });
        let error = match unless_stopped(stop, last).await {
            Some(Ok(last)) => return Ok(Some(last)),
            Some(Err(error)) => Some(error),
            None => None,
        };
        self.withdraw(caller, &id).await?;
        error.map_or(Ok(None), Err)
    }

    /// Cancel a run, and try again if that fails.
    async fn withdraw(&self, caller: &Caller, run: &str) -> Result<()> {
        let mut pause = PAUSES.0;
        for attempt in 1.. {
            match self.entry.project.engine.cancel(caller, run).await {
                Ok(_) => break,
                Err(error) if attempt == ATTEMPTS => {
                    return Err(runtime(format!(
                        "run {run} goes on, because it could not be cancelled: {error}"
                    )));
                }
                Err(_) => sleep(pause).await,
            }
            pause = (pause * 2).min(PAUSES.1);
        }
        Ok(())
    }
}
