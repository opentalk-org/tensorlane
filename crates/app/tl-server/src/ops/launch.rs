//! Plans and runs.
use bytes::Bytes;
use futures::{StreamExt, stream};
use tl_api::{Plan, Retry, Run, RunInfo, Source, Target};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_engine::{RetryRequest, RunDetails, RunOutcome, RunSubmission, SecretGrants};
use tl_run::{Caller, GitRevision, GitRun, RunId, Scope};
use tl_types::{RunStatus, TargetKey};

use super::{Task, unavailable};
use crate::http::{Answer, complete, record};
use crate::source::Frozen;

/// A request bound to one version of the code.
struct Order {
    caller: Caller,
    branch: String,
    targets: Vec<TargetKey>,
    cache: Option<String>,
    frozen: Frozen,
}

/// Tables that `file.tlane:table` or `file.tlane` names.
fn resolve(frozen: &Frozen, item: &str) -> Result<Vec<(String, TargetKey)>> {
    let names = &frozen.compilation.names;
    let file = format!("{item}:");
    let tables = names.tables.iter().filter(|(name, table)| {
        *name == item || name.starts_with(&file) && !table.ephemeral && !names.unresolved.contains(*name)
    });
    let found: Vec<_> =
        tables.map(|(name, table)| (name.clone(), TargetKey::from(table.row.target()))).collect();
    if found.is_empty() {
        return Err(Error::NotFound(format!("the source defines no {item}")));
    }
    Ok(found)
}

impl Task {
    async fn order(&self, caller: &Caller, plan: Plan<Source>) -> Result<Order> {
        if plan.selection.from_ref.is_some() {
            return Err(unavailable("a run that starts from the data of another version"));
        }
        if plan.locked && !plan.overrides.is_empty() {
            return Err(invalid("a locked run takes no other versions of its dependencies"));
        }
        let project = &self.entry.project;
        let named = plan.branch.or(plan.local_branch);
        let branch = named.clone().unwrap_or_else(|| project.branch.clone());
        let frozen = project.sources.freeze(&branch, &plan.source, &plan.overrides).await?;
        let (mut items, mut cache, mut branch) =
            (plan.selection.target.items(), plan.selection.cache, branch);
        if let Target::Preset(name) = &plan.selection.target {
            let preset = frozen.presets.get(name);
            let preset = preset.ok_or_else(|| Error::NotFound(format!("the project has no run {name}")))?;
            items.clone_from(&preset.targets);
            cache = cache.or_else(|| preset.cache.clone());
            if let (None, Some(own)) = (named, &preset.branch) {
                branch.clone_from(own);
            }
        }
        let found = items.iter().map(|item| resolve(&frozen, item)).collect::<Result<Vec<_>>>()?.concat();
        // The token names what the request named, such as a file. The engine asks for each of its tables.
        let mut scope = Scope::clone(&caller.scope);
        if let Some(runs) = &mut scope.runs {
            runs.extend(found.iter().map(|(name, _)| name.clone()));
        }
        let targets: Set<_> = found.into_iter().map(|(_, target)| target).collect();
        let caller = Caller { scope: scope.into(), ..caller.clone() };
        Ok(Order { caller, branch, targets: targets.into_iter().collect(), cache, frozen })
    }

    pub(super) async fn plan(&self, caller: &Caller, plan: Plan<Source>) -> Result<Answer> {
        let Order { caller, branch, targets, cache, frozen } = self.order(caller, plan).await?;
        let engine = &self.entry.project.engine;
        let plan = engine.plan(&caller, &frozen.compilation, &branch, &targets, cache.as_deref()).await?;
        Ok(Answer::complete(record("Plan", &plan.summary)?))
    }

    /// Values of the secrets that the code declares, as far as they are there and this caller may use them.
    async fn secrets_of(&self, caller: &Caller, frozen: &Frozen) -> Result<SecretGrants> {
        let nodes = frozen.compilation.graph.nodes.values();
        let names = nodes.flat_map(|node| node.secret_names()).map(str::to_owned).collect();
        self.entry.project.vault.available(&names, &caller.scope).await
    }

    /// Start a run. The answer has its first state, and without `detach` every later one.
    pub(super) async fn run(self, caller: Caller, run: Run<Source>) -> Result<Answer> {
        let Run { plan, expected_plan_hash, message, detach, trial } = run;
        if trial.is_some() {
            return Err(unavailable("a run of the first rows only"));
        }
        let overridden = !plan.overrides.is_empty();
        let Order { caller, branch, targets, cache, frozen } = self.order(&caller, plan).await?;
        let secrets = self.secrets_of(&caller, &frozen).await?;
        let kept = frozen.held.keep().await?;
        // The engine names the run, and gives the same name to a request that is sent again.
        let git = GitRun {
            run_id: RunId::new(),
            run_message: message,
            deps_overridden: kept.deps_overridden || overridden,
            ..kept
        };
        let (project, by, on) = (self.entry.project.clone(), caller.clone(), branch.clone());
        let work = async move {
            let (git_sha, run_message) = (git.git_sha.clone(), git.run_message.clone());
            let plan_hash = expected_plan_hash.clone().unwrap_or_default();
            let submission = RunSubmission {
                caller: caller.clone(),
                branch: branch.clone(),
                targets,
                git,
                cache,
                expected_plan_hash,
                detach: true,
                force_commit_on_hit: false,
                secrets,
            };
            let RunOutcome { run_id, status, commit, failed_commit, .. } =
                project.engine.run(submission, &frozen.compilation).await?;
            // Only a repeated request finds a run that failed already. The store knows why.
            if !matches!(status, RunStatus::Active | RunStatus::Cancelling | RunStatus::Succeeded)
                && let Some(known) = project.engine.run_info(&caller, &branch, Some(&run_id)).await?
            {
                return Ok(known.info);
            }
            let details = RunDetails::new(run_id, &branch, status, commit.or(failed_commit));
            Ok(RunInfo { git_sha, run_message, plan_hash, ..details.info })
        };
        let info = complete(work).await?;
        let first = stream::iter([record("Run", &info).map(Bytes::from)]);
        if detach || info.progress.state.terminal() {
            return Ok(Answer::Lines(first.boxed()));
        }
        let rest = self.follow(&by, on, &info);
        Ok(Answer::Lines(first.chain(rest).boxed()))
    }

    /// Repeat what failed. The engine has no detached retry, so this answers when it is over.
    pub(super) async fn retry(&self, caller: Caller, retry: Retry) -> Result<Answer> {
        let Retry { branch, run, workers, only_errors, filter } = retry;
        if workers.is_some() {
            return Err(unavailable("a limit to the workers of a retry"));
        }
        let project = self.entry.project.clone();
        let failed = match &run {
            Some(run) => {
                let known = project.engine.run_info(&caller, &branch, Some(run)).await?;
                let known = known.filter(|known| {
                    matches!(known.status, RunStatus::Failed | RunStatus::Partial | RunStatus::Cancelled)
                });
                known.map(|known| (known.info.progress.run, known.info.git_sha))
            }
            None => {
                let latest = project.engine.failures(&caller, &branch, "", None, 1).await?.latest;
                latest.map(|latest| (latest.run_id, latest.git_sha))
            }
        };
        let missing = || Error::NotFound(format!("no failed run to repeat on {branch}"));
        let (of, sha) = failed.ok_or_else(missing)?;
        let source = match sha.as_str() {
            "" => Source::Current,
            sha => Source::Commit(GitRevision::parse(sha)?),
        };
        let frozen = project.sources.freeze(&branch, &source, &Map::new()).await?;
        let secrets = self.secrets_of(&caller, &frozen).await?;
        frozen.held.keep().await?;
        let by = caller.clone();
        let work = async move {
            let (on, run_id) = (branch.clone(), of.clone());
            let request =
                RetryRequest { caller, branch, run_id, only_errors, filter, new_run: None, secrets };
            let RunOutcome { run_id, status, commit, failed_commit, .. } =
                project.engine.retry(request, &frozen.compilation).await?;
            let details = RunDetails::new(run_id, &on, status, commit.or(failed_commit));
            Ok(record("Run", &RunInfo { retry_of: Some(of), ..details.info })?.into())
        };
        self.change(&by, work).await
    }
}
