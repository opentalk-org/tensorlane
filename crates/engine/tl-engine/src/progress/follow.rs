//! Streams of what a run does, for one of this process as well as for one of another peer.
use std::sync::PoisonError;

use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use tl_core::{Error, Result};
use tl_run::{Caller, RunId};
use tl_types::{RunRecord, RunStatus};
use tokio::sync::watch;

use super::State;
use crate::engine::LocalEngine;
use crate::refs::names;
use crate::{RunDetails, access};

/// States of one run, from the one that it has now to the one it ends with.
pub type RunEvents = BoxStream<'static, Result<RunDetails>>;

/// A run that somebody follows.
struct Followed {
    engine: LocalEngine,
    caller: Caller,
    branch: String,
    run: RunId,
    record: RunRecord,
    state: watch::Receiver<State>,
    /// Whether somebody asked the run to stop.
    stop: watch::Receiver<bool>,
}

impl Followed {
    /// The state of the run now, and whether it has ended. Both are of the same moment.
    fn now(&mut self) -> (RunDetails, bool) {
        let going = if *self.stop.borrow_and_update() { RunStatus::Cancelling } else { RunStatus::Active };
        let state = self.state.borrow_and_update();
        let ended = state.ended.is_some();
        let (status, commit) = state.ended.clone().unwrap_or((going, None));
        let mut details = RunDetails::new(self.run.clone(), &self.branch, status, commit);
        details.info.git_sha.clone_from(&self.record.git.git_sha);
        details.info.run_message.clone_from(&self.record.git.run_message);
        state.describe(&mut details.info);
        (details, ended)
    }

    /// The next state, and whether it is the last one.
    async fn next(&mut self) -> Result<(RunDetails, bool)> {
        loop {
            tokio::select! {
                changed = self.state.changed() => if changed.is_err() { break },
                Ok(()) = self.stop.changed() => {}
            }
            let (details, ended) = self.now();
            if !ended {
                return Ok((details, false));
            }
        }
        // By now the store has what is known about the end. A run that changed nothing may leave no trace there.
        let left = self.engine.run_info(&self.caller, &self.branch, Some(&self.run)).await?;
        Ok((last(left, self.now().0)?, true))
    }
}

/// How a run ended: as the store knows it, or else as this process does. A stream never ends with a state that says that
/// the run still goes on.
fn last(left: Option<RunDetails>, now: RunDetails) -> Result<RunDetails> {
    let run = now.info.progress.run.clone();
    let mut known = left.into_iter().chain([now]);
    known.find(|details| details.info.progress.state.terminal()).ok_or_else(|| untraced(&run))
}

fn untraced(run: &RunId) -> Error {
    Error::NotFound(format!("run {run} ended and left no trace of how"))
}

impl LocalEngine {
    /// Follow a run of a branch, or `None` for one that the caller may not know of. The stream starts with its state now
    /// and ends with the one that it ends in. This process tells every change of its own runs at once, and looks
    /// for those of other peers with every heartbeat.
    pub async fn subscribe_run(
        &self,
        caller: &Caller,
        branch: &str,
        run_id: &str,
    ) -> Result<Option<RunEvents>> {
        let access = access::follow(&self.config().store_id, caller)?;
        access.branch(branch)?;
        names::id("run", run_id)?;
        let here = {
            let runs = self.services().runs.lock().unwrap_or_else(PoisonError::into_inner);
            runs.get(run_id).map(|run| (run.now(), run.live.follow(), run.stop.subscribe()))
        };
        let Some((record, state, stop)) = here else {
            return self.follow_elsewhere(caller, branch, run_id).await;
        };
        if record.branch != branch || !access.follows(&record.name) {
            return Ok(None);
        }
        let mut run = Followed {
            engine: self.clone(),
            caller: caller.clone(),
            branch: branch.to_owned(),
            run: run_id.to_owned(),
            record,
            state,
            stop,
        };
        // The end of a run comes once, as the store knows it.
        let (first, ended) = run.now();
        let first = (!ended).then_some(Ok(first));
        let rest = stream::try_unfold(Some(run), |run| async move {
            let Some(mut run) = run else { return Ok::<_, Error>(None) };
            let (details, last) = run.next().await?;
            Ok(Some((details, (!last).then_some(run))))
        });
        Ok(Some(stream::iter(first).chain(rest).boxed()))
    }

    async fn follow_elsewhere(
        &self,
        caller: &Caller,
        branch: &str,
        run_id: &str,
    ) -> Result<Option<RunEvents>> {
        let Some(first) = self.run_info(caller, branch, Some(run_id)).await? else { return Ok(None) };
        let going = !first.info.progress.state.terminal();
        let about = (self.clone(), caller.clone(), branch.to_owned(), run_id.to_owned());
        let rest = stream::try_unfold(going.then_some(about), |about| async move {
            let Some((engine, caller, branch, run)) = about else { return Ok::<_, Error>(None) };
            tokio::time::sleep(engine.services().heartbeat).await;
            // A stream that just ended would look as if the run still went on.
            let details =
                engine.run_info(&caller, &branch, Some(&run)).await?.ok_or_else(|| untraced(&run))?;
            let going = !details.info.progress.state.terminal();
            Ok(Some((details, going.then_some((engine, caller, branch, run)))))
        });
        Ok(Some(stream::once(async move { Ok(first) }).chain(rest).boxed()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progress::{Live, Outline};

    #[tokio::test]
    async fn a_run_that_vanished_never_ends_as_an_active_one() {
        let details = |status, commit| RunDetails::new("r".into(), "main", status, commit);
        let live = Live::new("plan".into(), Outline::default());
        let mut state = live.follow();
        drop(live);
        assert!(state.changed().await.is_err() && state.borrow().ended.is_none());
        for going in [RunStatus::Active, RunStatus::Cancelling] {
            for left in [None, Some(details(RunStatus::Active, None))] {
                assert!(matches!(last(left, details(going, None)), Err(Error::NotFound(_))));
            }
            let stored = details(RunStatus::Succeeded, Some("c".into()));
            assert_eq!(last(Some(stored), details(going, None)).unwrap().status, RunStatus::Succeeded);
        }
        assert_eq!(last(None, details(RunStatus::Failed, None)).unwrap().status, RunStatus::Failed);
    }
}
