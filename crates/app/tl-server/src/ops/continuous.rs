//! Runs that repeat whenever their inputs or their code change, until somebody stops them. Each belongs to the
//! process that started it and ends with that. What it computes are ordinary runs, which every replica knows.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use tl_api::{ContinuousRun, Permission, Reply, Run, RunInfo, Source};
use tl_core::{Error, Result, Set, invalid, runtime};
use tl_engine::RunDetails;
use tl_run::{Caller, Scope, StoreId};
use tl_types::RunStatus;
use tokio::sync::watch;

use super::Task;
use super::launch::{Order, within};
use super::observe::said;
use crate::http::Answer;
use crate::sealing::{hex, random};

mod repeat;
use repeat::{Goal, note};

/// Continuous runs of one project at once.
const RUNNING: usize = 16;
/// Those that ended and can still be asked about.
const ENDED: usize = 64;
/// The longest wait for a state in which nothing changes any more.
const DEBOUNCE: Duration = Duration::from_secs(3600);

struct Held {
    store: StoreId,
    /// Who started it. They may follow and stop it, also when they may run its preset but not each target.
    owner: String,
    /// The branch under which it is known.
    branch: String,
    /// All branches and targets that it had so far, since its state says something about each. A preset may change
    /// between two runs, and whoever follows this one needs the right to all of them.
    branches: Set<String>,
    targets: Set<String>,
    state: watch::Receiver<RunInfo>,
    stop: watch::Sender<bool>,
}

impl Held {
    fn over(&self) -> bool {
        self.state.borrow().progress.state.terminal()
    }

    /// Whether the caller started this one. All who come without a token are one.
    fn of(&self, caller: &Caller) -> bool {
        self.owner == caller.principal && caller.scope.granted("run")
    }
}

#[derive(Default)]
struct All {
    /// The oldest first.
    held: VecDeque<Held>,
    /// The server ends, so none starts any more.
    closed: bool,
}

#[derive(Default)]
pub(crate) struct Continuous(Mutex<All>);

/// What a caller may start and stop. A token that reads only some tables may still run all of them.
fn runs(scope: &Scope) -> Option<&Set<String>> {
    scope.runs.as_ref()
}

/// The engine has the same rule for the runs that it knows.
fn follows(scope: &Scope, target: &str) -> bool {
    scope.granted("read") && within(scope.tables.as_ref(), target)
        || scope.granted("run") && within(runs(scope), target)
}

impl Continuous {
    fn all(&self) -> MutexGuard<'_, All> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn running(&self) -> bool {
        self.all().held.iter().any(|held| !held.over())
    }

    /// Whether one of this project goes on.
    pub fn runs_in(&self, store: &StoreId) -> bool {
        self.all().held.iter().any(|held| held.store == *store && !held.over())
    }

    fn open(&self, new: Held) -> Result<()> {
        let mut all = self.all();
        if all.closed {
            return Err(runtime("the server is stopping"));
        }
        let all = &mut all.held;
        if all.iter().filter(|held| held.store == new.store && !held.over()).count() >= RUNNING {
            return Err(invalid(format!("a project has up to {RUNNING} continuous runs, stop one first")));
        }
        let mut old = all.iter().filter(|held| held.over()).count().saturating_sub(ENDED - 1);
        all.retain(|held| {
            let drop = old > 0 && held.over();
            old -= usize::from(drop);
            !drop
        });
        all.push_back(new);
        Ok(())
    }

    /// Stop all of them for good, and wait until they and the runs that they started have ended.
    pub async fn close(&self) {
        let states: Vec<_> = {
            let mut all = self.all();
            all.closed = true;
            all.held.iter().map(|held| (held.stop.send_replace(true), held.state.clone()).1).collect()
        };
        for mut state in states {
            // It fails only if the task is gone, which is an end too.
            let _ended = state.wait_for(|info| info.progress.state.terminal()).await;
        }
    }

    fn find<T>(&self, caller: &Caller, run: &str, get: impl FnOnce(&Held) -> T) -> Option<T> {
        let all = self.all();
        let held = all.held.iter().find(|held| held.state.borrow().progress.run == run)?;
        let scope = &caller.scope;
        let seen = held.store == caller.store
            && held.branches.iter().all(|branch| scope.enters(branch))
            && (held.of(caller) || held.targets.iter().all(|target| follows(scope, target)));
        seen.then(|| get(held))
    }

    /// Note what one is about to run, before its state says anything about that.
    fn reaches(&self, run: &str, order: &Order) {
        let mut all = self.all();
        let held = all.held.iter_mut().find(|held| held.state.borrow().progress.run == run);
        if let Some(held) = held {
            held.branches.insert(order.branch.clone());
            held.targets.extend(order.names.iter().cloned());
        }
    }

    /// The state of one that the caller may follow.
    pub fn info(&self, caller: &Caller, branch: &str, run: &str) -> Option<RunInfo> {
        self.find(caller, run, |held| (held.branch == branch).then(|| held.state.borrow().clone())).flatten()
    }

    /// Every state from now on of one that the caller may follow. Each is checked anew, because it may say something
    /// about what the run has reached only since the one before.
    pub fn follow(
        self: &Arc<Self>,
        caller: &Caller,
        branch: &str,
        run: &str,
    ) -> Option<BoxStream<'static, Result<RunInfo>>> {
        let state =
            self.find(caller, run, |held| (held.branch == branch).then(|| held.state.clone())).flatten()?;
        let about = (self.clone(), caller.clone(), branch.to_owned(), run.to_owned());
        let next = |(mut state, about, first): (watch::Receiver<RunInfo>, _, bool)| async move {
            // It fails only if the task is gone.
            if !first && state.changed().await.is_err() {
                return Ok(None);
            }
            state.mark_unchanged();
            let (all, caller, branch, run): &(Arc<Self>, Caller, String, String) = &about;
            let missing = || Error::NotFound(format!("no run {run} on {branch}"));
            let info = all.info(caller, branch, run).ok_or_else(missing)?;
            Ok(Some((info, (state, about, false))))
        };
        Some(stream::try_unfold((state, about, true), next).boxed())
    }

    /// Stop one, and wait for its end. Returns whether it was running, or `None` for another kind of run.
    pub async fn stop(&self, caller: &Caller, run: &str) -> Result<Option<bool>> {
        let found = self.find(caller, run, |held| {
            let allowed =
                held.of(caller) || held.targets.iter().all(|target| within(runs(&caller.scope), target));
            (allowed, held.over(), held.stop.clone(), held.state.clone())
        });
        let Some((allowed, over, stop, mut state)) = found else { return Ok(None) };
        if !allowed {
            return Err(Error::PermissionDenied("this token does not allow stopping this run".into()));
        }
        if over {
            return Ok(Some(false));
        }
        stop.send_replace(true);
        // It fails only if the task is gone, which is an end too.
        let _ended = state.wait_for(|info| info.progress.state.terminal()).await;
        Ok(Some(true))
    }
}

impl Task {
    pub(super) async fn run_on(&self, caller: Caller, ask: ContinuousRun<Source>) -> Result<Answer> {
        let ContinuousRun { run, options } = ask;
        let Run { plan, expected_plan_hash, message, detach, trial } = run;
        if trial.is_some() {
            return Err(invalid("a try runs once, not continuously"));
        }
        if plan.selection.from_ref.is_some() {
            return Err(invalid("a continuous run starts from the head of its branch"));
        }
        let goal = Goal {
            run: hex(&random::<16>()?),
            // The key is that of this request. Each run that follows is one of its own.
            caller: Caller { once: None, ..caller.clone() },
            plan,
            message,
            debounce: Duration::from_millis(options.debounce_ms).min(DEBOUNCE),
            idle: options.idle_ttl_s.map(Duration::from_secs),
        };
        let task = self.again();
        let work = async move {
            let order = task.order(&goal.caller, goal.plan.clone(), Permission::Run).await?;
            let planned = task.outlook(&order).await?;
            if expected_plan_hash.is_some_and(|expected| expected != planned.plan_hash) {
                return Err(Error::PlanStale);
            }
            if let Some(refused) = planned.refused {
                return Err(invalid(refused));
            }
            // Each repetition names this source again, however many others were staged since.
            order.frozen.held.keep().await?;
            let details = RunDetails::new(goal.run.clone(), &order.branch, RunStatus::Active, None);
            let run_message = goal.message.clone();
            let first = RunInfo { run_message, plan_hash: planned.plan_hash, ..details.info };
            let ((state, seen), (stop, halt)) = (watch::channel(first.clone()), watch::channel(false));
            let store = task.entry.project.store.clone();
            let held = Held {
                store,
                owner: goal.caller.principal.clone(),
                branches: Set::from([order.branch.clone()]),
                branch: order.branch,
                targets: order.names.into_iter().collect(),
                state: seen,
                stop,
            };
            task.server.continuous.open(held)?;
            tokio::spawn(async move {
                let end = task.repeat(&goal, &state, halt).await;
                note(&state, |info| info.progress.state = end);
            });
            said(first)
        };
        let first = self.server.repeats.run(caller.once.as_ref(), self.admitted(work)).await?;
        if detach {
            return Ok(Answer::complete(first));
        }
        let Ok(Reply::Run(info)) = serde_json::from_slice(&first) else {
            return Err(runtime("a run without a first state"));
        };
        let rest = self.follow(&caller, info.branch.clone(), &info);
        Ok(Answer::Lines(stream::iter([Ok::<Bytes, Error>(first)]).chain(rest).boxed()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_continuous_run_is_there_only_for_those_who_may_follow_it() {
        let details = RunDetails::new("r".into(), "main", RunStatus::Active, None);
        let ((_state, seen), (stop, _halt)) = (watch::channel(details.info), watch::channel(false));
        let store = StoreId("s".into());
        let all = Arc::new(Continuous::default());
        let (branches, targets) = (Set::from(["main".to_owned()]), Set::from(["a.tlane:b".to_owned()]));
        let (branch, owner) = ("main".into(), "owner".into());
        all.open(Held { store: store.clone(), owner, branch, branches, targets, state: seen, stop }).unwrap();
        assert!(all.running());
        let caller = |change: fn(&mut Scope)| {
            let mut scope = Scope::clone(&Scope::everything());
            change(&mut scope);
            Caller { scope: scope.into(), ..Caller::unlimited("p", store.clone()) }
        };
        let sees = |caller: &Caller| all.info(caller, "main", "r").is_some();
        assert!(sees(&caller(|_| {})));
        assert!(sees(&caller(|scope| scope.tables = Some(Set::from(["a.tlane:b".to_owned()])))));
        for limited in [
            caller(|scope| {
                scope.tables = Some(Set::from(["a.tlane:other".to_owned()]));
                scope.runs = Some(Set::new());
            }),
            caller(|scope| scope.branches = Some(Set::from(["exp/*".to_owned()]))),
            Caller::unlimited("p", StoreId("other".into())),
        ] {
            assert!(!sees(&limited));
        }
        // What a token reads says nothing about what it runs.
        assert!(sees(&caller(|scope| scope.tables = Some(Set::from(["a.tlane:other".to_owned()])))));
        assert!(all.info(&caller(|_| {}), "exp/a", "r").is_none(), "it is on another branch");
        // Whoever started it may have the right to its preset only.
        let mut starter = caller(|scope| (scope.tables, scope.runs) = (Some(Set::new()), Some(Set::new())));
        assert!(!sees(&starter));
        starter.principal = "owner".into();
        assert!(sees(&starter));
    }
}
