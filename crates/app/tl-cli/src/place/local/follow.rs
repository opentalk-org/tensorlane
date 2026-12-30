//! `--continuous`: run whenever there is something to do, until Ctrl-C.
use std::time::Duration;

use tl_api::{RunInfo, RunState};
use tl_core::{Error, Result};
use tokio::time::Instant;

use super::{Local, PAUSES, stop::Stop};
use crate::place::Order;

/// Pauses before the same plan is submitted again, after an error that may go away by itself.
const RETRIES: (Duration, Duration) = (Duration::from_millis(500), Duration::from_secs(30));

/// A plan that did not succeed.
struct Failed {
    plan: String,
    /// When to submit it again. `None` if the same work would fail again.
    again: Option<Instant>,
}

/// Whether an error says that the code or what was asked is wrong, so that only a change helps.
fn lasting(error: &Error) -> bool {
    matches!(error, Error::Definition(_) | Error::Schema(_) | Error::Planning(_))
}

/// Tells what goes on, on standard error, since the last run is the answer. The same reason to wait is said once.
#[derive(Default)]
struct Voice(Option<String>);

impl Voice {
    fn say(&mut self, text: String) {
        if self.0.as_ref() != Some(&text) {
            eprintln!("{text}");
            self.0 = Some(text);
        }
    }

    fn waits(&mut self, why: impl std::fmt::Display) {
        self.say(format!("waiting for a change: {why}"));
    }

    fn ran(&mut self, info: &RunInfo) {
        self.0 = None;
        let state = match &info.progress.state {
            RunState::Succeeded(commit) => format!("succeeded  {commit}"),
            RunState::Partial(commit) => format!("was partial  {commit}"),
            RunState::Cancelled => "was cancelled".into(),
            _ => "failed".into(),
        };
        let why = info.error.as_ref().map(|error| format!(": {error}")).unwrap_or_default();
        eprintln!("run {} {state}{why}", info.progress.run);
    }
}

impl Local {
    /// Returns the last run, or a cancelled one if there was nothing to do. A plan sees each change that matters:
    /// of the source, of the branch and of inputs outside of the store.
    pub(super) async fn follow(&self, order: Order, debounce: Duration) -> Result<RunInfo> {
        let (mut stop, mut voice) = (Stop::new()?, Voice::default());
        let (mut pause, mut backoff) = (Duration::ZERO, RETRIES.0);
        let (mut failed, mut last) = (None::<Failed>, None::<RunInfo>);
        while !stop.within(pause).await {
            pause = (pause * 2).clamp(PAUSES.0, PAUSES.1);
            let Some(planned) = stop.unless(self.plan(order.clone())).await else { break };
            let plan = match planned {
                Ok(plan) if plan.stages.is_empty() => {
                    voice.waits("everything is up to date");
                    continue;
                }
                Ok(plan) => plan.plan_hash,
                // Broken code is no end: the next change may repair it.
                Err(error) => {
                    voice.waits(&error);
                    continue;
                }
            };
            match &failed {
                Some(failed) if failed.plan == plan => {
                    if failed.again.is_none_or(|at| Instant::now() < at) {
                        continue;
                    }
                }
                _ => backoff = RETRIES.0,
            }
            // Changes often come together, so wait until there are no more.
            if stop.within(debounce).await {
                break;
            }
            pause = PAUSES.0;
            let order = Order { expected_plan_hash: Some(plan.clone()), ..order.clone() };
            match self.run_until(order, false, &mut stop).await {
                Ok(None) => break,
                Ok(Some(info)) => {
                    voice.ran(&info);
                    let succeeded = matches!(info.progress.state, RunState::Succeeded(_));
                    failed = (!succeeded).then_some(Failed { plan, again: None });
                    last = Some(info);
                }
                // Something changed again.
                Err(Error::PlanStale) => {}
                Err(error) if lasting(&error) => {
                    voice.waits(&error);
                    failed = Some(Failed { plan, again: None });
                }
                Err(error) => {
                    voice.say(format!("trying again: {error}"));
                    failed = Some(Failed { plan, again: Some(Instant::now() + backoff) });
                    backoff = (backoff * 2).min(RETRIES.1);
                }
            }
        }
        Ok(last.unwrap_or_else(|| self.unstarted()))
    }
}
