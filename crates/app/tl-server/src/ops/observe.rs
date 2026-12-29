//! What became of runs, and the health of a project. Their only record is in the store, so any replica answers
//! for all of them.
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use tl_api::{About, Event, Fault, Health, Observe, Operation, Reply, RunInfo, watchable};
use tl_core::{Error, Result, invalid};
use tl_run::{Caller, RunId};
use tokio::time::{Instant, sleep, timeout_at};

use super::Task;
use crate::http::{Answer, Lines, line};

/// Pauses between two looks at a run.
pub(super) const PAUSES: (Duration, Duration) = (Duration::from_millis(50), Duration::from_secs(2));
/// Between two samples of the health.
const SAMPLE: Duration = Duration::from_secs(5);

pub(super) fn said(info: RunInfo) -> Result<Bytes> {
    line(&Reply::Run(Box::new(info))).map(Bytes::from)
}

impl Task {
    /// What is known about a run, or about the latest one. One that the caller may not follow is not there.
    async fn run_now(&self, caller: &Caller, branch: &str, run: Option<&str>) -> Result<RunInfo> {
        let continuous = run.and_then(|run| self.server.continuous.info(caller, branch, run));
        if let Some(info) = continuous {
            return Ok(info);
        }
        let found = self.entry.project.engine.run_info(caller, branch, run).await?;
        let missing = || match run {
            Some(run) => Error::NotFound(format!("no run {run} on {branch}")),
            None => Error::NotFound(format!("{branch} has no runs")),
        };
        Ok(found.ok_or_else(missing)?.info)
    }

    /// Each new state of a run up to the last one. States come in order, and those up to `known` are left out.
    pub(super) fn states(
        &self,
        caller: &Caller,
        branch: String,
        run: RunId,
        known: Option<u64>,
    ) -> BoxStream<'static, Result<RunInfo>> {
        let first = (self.again(), caller.clone(), branch, run, known, false);
        type Seen = (Task, Caller, String, RunId, Option<u64>, bool);
        let next = |(task, caller, branch, run, known, over): Seen| async move {
            if over {
                return Ok(None);
            }
            let mut pause = PAUSES.0;
            loop {
                let info = task.run_now(&caller, &branch, Some(&run)).await?;
                let sequence = info.progress.sequence;
                // A new run is at 0, which nobody may miss.
                if known.is_none_or(|known| sequence > known) {
                    let over = info.progress.state.terminal();
                    return Ok(Some((info, (task, caller, branch, run, Some(sequence), over))));
                }
                sleep(pause).await;
                pause = (pause * 2).min(PAUSES.1);
            }
        };
        stream::try_unfold(first, next).boxed()
    }

    /// The states of a run after one that was said already.
    pub(super) fn follow(&self, caller: &Caller, branch: String, info: &RunInfo) -> Lines {
        let states = self.states(caller, branch, info.progress.run.clone(), Some(info.progress.sequence));
        states.map(|info| said(info?)).boxed()
    }

    pub(super) async fn observe(
        &self,
        caller: &Caller,
        branch: String,
        run: Option<RunId>,
        mode: Observe,
    ) -> Result<Answer> {
        let mut latest = self.run_now(caller, &branch, run.as_deref()).await?;
        if latest.progress.state.terminal() || matches!(mode, Observe::Once) {
            return Ok(Answer::complete(said(latest)?));
        }
        let (id, known) = (latest.progress.run.clone(), latest.progress.sequence);
        let mut states = self.states(caller, branch, id, Some(known));
        let Observe::Wait { timeout_ms } = mode else {
            let first = stream::iter([Ok(latest)]);
            return Ok(Answer::Lines(first.chain(states).map(|info| said(info?)).boxed()));
        };
        let limit = timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms.min(86_400_000)));
        let last = async {
            while let Some(info) = states.try_next().await? {
                latest = info;
            }
            Ok::<_, Error>(())
        };
        match limit {
            // Too late is no error: the caller gets what is known by then.
            Some(limit) => timeout_at(limit, last).await.unwrap_or(Ok(()))?,
            None => last.await?,
        }
        Ok(Answer::complete(said(latest)?))
    }

    /// A sample now, and with `watch` whenever it differs from the one before.
    fn samples(&self, caller: &Caller, watch: bool) -> BoxStream<'static, Result<Health>> {
        let (project, caller) = (self.entry.project.clone(), caller.clone());
        // It does not hold on to the count, or each of these streams would pass for a query.
        let queries = self.server.queries.get(&project.name).map(Arc::downgrade).unwrap_or_default();
        let next = move |seen: Option<(u32, u32)>| {
            let (project, caller, queries) = (project.clone(), caller.clone(), queries.clone());
            async move {
                loop {
                    let runs = project.engine.active_runs(&caller).await?.len();
                    // The one of the server is no query.
                    let open = queries.strong_count().saturating_sub(1);
                    let count = |count: usize| u32::try_from(count).unwrap_or(u32::MAX);
                    let counts = (count(open), count(runs));
                    if seen != Some(counts) {
                        let (active_queries, active_runs) = counts;
                        // Nobody owns a store: every replica is as good as another.
                        let store = project.store.clone();
                        let health = Health { store, owner_term: 0, active_queries, active_runs };
                        return Ok(Some((health, Some(counts))));
                    }
                    sleep(SAMPLE).await;
                }
            }
        };
        let all = stream::try_unfold(None, next);
        if watch { all.boxed() } else { all.take(1).boxed() }
    }

    pub(super) fn health(&self, caller: &Caller, watch: bool) -> Result<Answer> {
        let samples = self.samples(caller, watch);
        Ok(Answer::Lines(samples.map(|health| line(&Reply::Health(health?)).map(Bytes::from)).boxed()))
    }

    /// Several subjects on one stream. One that ends or fails leaves the others alone.
    pub(super) fn watch(&self, caller: &Caller, watched: Vec<Operation>) -> Result<Answer> {
        // It allows only `Watch` for runs, so each of these goes on until its run is over.
        watchable(&watched)?;
        let subjects = (0u32..).zip(watched).map(|(of, operation)| {
            let about = About::request(&operation);
            let replies = match operation {
                Operation::Observe { branch, run: Some(run), .. } => {
                    let states = self.states(caller, branch, run, None);
                    states.map_ok(|info| Reply::Run(Box::new(info))).boxed()
                }
                Operation::Observe { branch, run: None, .. } => {
                    let (task, caller) = (self.again(), caller.clone());
                    let latest = async move {
                        let info = task.run_now(&caller, &branch, None).await?;
                        Ok::<_, Error>(task.states(&caller, branch, info.progress.run, None))
                    };
                    let states = stream::once(latest).try_flatten();
                    states.map_ok(|info| Reply::Run(Box::new(info))).boxed()
                }
                Operation::Subscribe(table) => {
                    self.deltas(caller, table).map_ok(|delta| Reply::Delta(Box::new(delta))).boxed()
                }
                Operation::Health { .. } => self.samples(caller, true).map_ok(Reply::Health).boxed(),
                _ => stream::iter([Err(invalid("this operation cannot be watched"))]).boxed(),
            };
            // Nothing follows a failure, so only a subject that ends well says so.
            let events = replies.map_ok(Some).chain(stream::iter([Ok(None)]));
            let events = events.scan(false, move |failed, reply| {
                let ended = std::mem::replace(failed, reply.is_err());
                let event = |reply| line(&Reply::Event(Box::new(Event::new(of, reply))));
                let said = match reply {
                    Ok(reply) => event(reply.unwrap_or(Reply::Done)),
                    Err(error) => {
                        let fault = Fault::new(&error, about.clone());
                        line(&serde_json::json!({"Event": {"of": of, "reply": {"Failed": fault}}}))
                    }
                };
                std::future::ready((!ended).then(|| said.map(Bytes::from)))
            });
            events.boxed()
        });
        Ok(Answer::Lines(stream::select_all(subjects.collect::<Vec<_>>()).boxed()))
    }
}
