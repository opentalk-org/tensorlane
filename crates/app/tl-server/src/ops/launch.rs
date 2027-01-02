//! Plans and runs.
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, stream};
use tl_api::{Permission, Plan, PlanSummary, Retry, Run, RunInfo, Source, Target, Trial};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_engine::{
    RetryRequest, RunDetails, RunOptions, RunOutcome, RunSubmission, SecretGrants, resolve_target,
};
use tl_graph::{Compilation, InputSpec, OpKind, OpNode, SourceMap};
use tl_run::{Caller, GitRevision, GitRun, RunId, Scope};
use tl_types::{RunStatus, TargetKey};

use super::{Task, brings};
use crate::http::{Answer, complete, record};
use crate::source::{Frozen, Preset};

/// Most units of a retry at once. No cluster has as many places for them.
const WORKERS: u32 = 1 << 16;

/// A request bound to one version of the code.
pub(super) struct Order {
    pub caller: Caller,
    /// What the caller may do, without the names of the targets.
    pub asked: Arc<Scope>,
    pub branch: String,
    /// What the targets are called.
    pub names: Vec<String>,
    targets: Vec<TargetKey>,
    cache: Option<String>,
    /// The version with the data to start from, if that is not the head of the branch.
    pub from: Option<String>,
    pub frozen: Frozen,
    /// The request replaced dependencies.
    overridden: bool,
}

impl Order {
    /// The dependencies whose code the targets use, by the names that the project has for them.
    pub fn dependencies(&self) -> Vec<String> {
        let Compilation { graph, names } = &*self.frozen.compilation;
        let used = graph.needed(self.targets.iter().map(|target| &target.node));
        let made = names.sources.iter().filter(|(_, made)| made.iter().any(|node| used.contains(node)));
        let mut files: Set<&str> = made.map(|(file, _)| file.as_str()).collect();
        used.iter().filter_map(|id| graph.nodes.get(*id)).for_each(|node| reads(node, names, &mut files));
        let aliases = files.into_iter().filter_map(|file| file.strip_prefix('@')?.split_once('/'));
        aliases.map(|(alias, _)| alias.to_owned()).collect::<Set<_>>().into_iter().collect()
    }
}

/// The files whose code or data an operation uses, with those of the operations in a loop.
fn reads<'a>(node: &'a OpNode, names: &'a SourceMap, files: &mut Set<&'a str>) {
    let mut own = None;
    match &node.kind {
        OpKind::Loop { body, .. } => body.nodes.values().for_each(|node| reads(node, names, files)),
        OpKind::Input(InputSpec::External { uri, .. }) => files.extend([uri.as_str()]),
        OpKind::Compute { call, .. } => {
            files.insert(call.file.as_str());
            own = Some(call.file.as_str());
        }
        _ => {}
    }
    let code = names
        .implementations
        .get(&node.op_hash)
        .filter(|code| own.is_none_or(|file| code.reaches.iter().any(|reached| reached == file)));
    files.extend(code.into_iter().flat_map(|code| &code.reaches).map(String::as_str));
}

fn preset_of<'a>(frozen: &'a Frozen, name: &str) -> Result<&'a Preset> {
    frozen.presets.get(name).ok_or_else(|| Error::NotFound(format!("the project has no run {name}")))
}

/// The targets that a token for a preset may run: those that the committed code of the project gives it. Nobody has
/// agreed to changes that are in no commit, so those give nothing.
fn preset_targets(frozen: &Frozen, name: &str) -> Result<Set<String>> {
    let Some(preset) = frozen.presets.get(name).filter(|_| !frozen.edited) else { return Ok(Set::new()) };
    let targets = preset.targets.iter().map(|item| resolve_target(&frozen.compilation.names, item));
    Ok(targets.collect::<Result<Vec<_>>>()?.concat().into_iter().map(|(name, _)| name).collect())
}

/// Whether `items` allow a target, which they can also do with its whole file.
pub(super) fn within(items: Option<&Set<String>>, target: &str) -> bool {
    items.is_none_or(|items| {
        items.contains(target) || target.split_once(':').is_some_and(|(file, _)| items.contains(file))
    })
}

impl Task {
    /// Bind a request to its code. `to` says what the caller is about to do with it: plan it, which is `Read`, or
    /// run it.
    pub(super) async fn order(&self, caller: &Caller, plan: Plan<Source>, to: Permission) -> Result<Order> {
        if plan.locked && !plan.overrides.is_empty() {
            return Err(invalid("a locked run takes no other versions of its dependencies"));
        }
        let overridden = !plan.overrides.is_empty();
        let from = plan.selection.from_ref;
        let project = &self.entry.project;
        let named = plan.branch.is_some();
        let mut branch = plan.branch.or(plan.local_branch).unwrap_or_else(|| project.branch.clone());
        // No code of a branch is read before the caller may enter it.
        caller.scope.branch(&branch)?;
        self.check_source(caller, &plan.source).await?;
        // Each names a Git object of another repository.
        if overridden {
            brings(caller)?;
        }
        let mut frozen = project.sources.freeze(&branch, &plan.source, &plan.overrides).await?;
        let (mut items, mut cache) = (plan.selection.target.items(), plan.selection.cache);
        let preset = match &plan.selection.target {
            Target::Preset(name) => Some(name),
            _ => None,
        };
        if let Some(name) = preset {
            let own = preset_of(&frozen, name)?.branch.clone();
            if let Some(own) = own.filter(|own| !named && *own != branch) {
                // It runs there, so what runs is the code of that branch.
                caller.scope.branch(&own)?;
                frozen = project.sources.freeze(&own, &plan.source, &plan.overrides).await?;
                branch = own;
            }
            let preset = preset_of(&frozen, name)?;
            items.clone_from(&preset.targets);
            cache = cache.or_else(|| preset.cache.clone());
        }
        let found = items.iter().map(|item| resolve_target(&frozen.compilation.names, item));
        let found = found.collect::<Result<Vec<_>>>()?.concat();
        if let Some(preset) = preset.filter(|_| to == Permission::Run) {
            let names = found.iter().map(|(name, _)| name);
            let more: Vec<_> = names.filter(|name| !within(caller.scope.runs.as_ref(), name)).collect();
            if !more.is_empty() {
                let given = match plan.source {
                    Source::Current if !overridden => preset_targets(&frozen, preset)?,
                    // Whoever sends the code chooses what a preset there runs, so ask the code of the project.
                    _ => {
                        let own = project.sources.freeze(&branch, &Source::Current, &Map::new()).await?;
                        preset_targets(&own, preset)?
                    }
                };
                if let Some(name) = more.into_iter().find(|name| !given.contains(*name)) {
                    return Err(Error::PermissionDenied(format!("this token does not allow run for {name}")));
                }
            }
        }
        // The token names what the request named, such as a file. The engine asks for each of its tables.
        let mut scope = Scope::clone(&caller.scope);
        if let Some(runs) = &mut scope.runs {
            runs.extend(found.iter().map(|(name, _)| name.clone()));
        }
        let names = found.iter().map(|(name, _)| name.clone()).collect::<Set<_>>().into_iter().collect();
        let targets: Set<_> = found.into_iter().map(|(_, target)| target).collect();
        let asked = caller.scope.clone();
        let caller = Caller { scope: scope.into(), ..caller.clone() };
        let targets = targets.into_iter().collect();
        Ok(Order { caller, asked, branch, names, targets, cache, from, frozen, overridden })
    }

    pub(super) async fn plan(&self, caller: &Caller, plan: Plan<Source>) -> Result<Answer> {
        let order = self.order(caller, plan, Permission::Read).await?;
        Ok(Answer::complete(record("Plan", &self.outlook(&order).await?)?))
    }

    /// What a run of the order would do now.
    pub(super) async fn outlook(&self, order: &Order) -> Result<PlanSummary> {
        let Order { branch, targets, cache, from, frozen, .. } = order;
        let (caller, refused) = self.vetted(order, branch, from.is_some()).await?;
        let (engine, from) = (&self.entry.project.engine, from.as_deref());
        let planned =
            engine.plan_with_from(&caller, &frozen.compilation, branch, targets, cache.as_deref(), from);
        let summary = planned.await?.summary;
        Ok(PlanSummary { refused: summary.refused.or(refused), ..summary })
    }

    /// The caller as the engine has to take it for results that go to `into`, and why this code may not go there.
    /// Code that is committed may still start from data that is not, if it is `seeded`. On their own machine people
    /// do as they like.
    async fn vetted(&self, order: &Order, into: &str, seeded: bool) -> Result<(Caller, Option<String>)> {
        let (changed, project) = (order.overridden || order.frozen.edited, &self.entry.project);
        let strict = project.hosted
            && (changed || seeded)
            && ((order.frozen.protects)(into) || project.sources.protects(into).await?);
        if !strict {
            return Ok((order.caller.clone(), None));
        }
        let refused = changed.then(|| {
            format!("branch {into} is protected and takes no uncommitted changes, commit them first")
        });
        Ok((order.caller.committing(into), refused))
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
        let order = self.order(&caller, plan, Permission::Run).await?;
        let by = order.caller.clone();
        let info = self.start(order, message, expected_plan_hash, trial).await?;
        let first = stream::iter([record("Run", &info).map(Bytes::from)]);
        if detach || info.progress.state.terminal() {
            return Ok(Answer::Lines(first.boxed()));
        }
        let rest = self.follow(&by, info.branch.clone(), &info);
        Ok(Answer::Lines(first.chain(rest).boxed()))
    }

    /// Start a run, also when its sender leaves, and return its first state.
    pub(super) async fn start(
        &self,
        order: Order,
        message: String,
        expected_plan_hash: Option<String>,
        trial: Option<Trial>,
    ) -> Result<RunInfo> {
        // Where the results go, which for a try is never the branch that it tries.
        let tried = |trial: &Trial| trial.into.clone().unwrap_or_else(|| Trial::branch(&order.branch));
        let into = trial.as_ref().map_or_else(|| order.branch.clone(), tried);
        // A try starts from the branch that it tries.
        let seeded = order.from.is_some() || trial.is_some();
        let (caller, refused) = self.vetted(&order, &into, seeded).await?;
        if let Some(refused) = refused {
            return Err(Error::PermissionDenied(refused));
        }
        let Order { branch, targets, cache, from, frozen, overridden, .. } = order;
        let options = RunOptions { from, trial };
        let secrets = self.secrets_of(&caller, &frozen).await?;
        let kept = frozen.held.keep().await?;
        // The engine names the run, and gives the same name to a request that is sent again.
        let git = GitRun {
            run_id: RunId::new(),
            run_message: message,
            deps_overridden: kept.deps_overridden || overridden,
            ..kept
        };
        let project = self.entry.project.clone();
        let counts = self.server.counts(&project.name).unwrap_or_default();
        let work = async move {
            let (git_sha, run_message) = (git.git_sha.clone(), git.run_message.clone());
            let plan_hash = expected_plan_hash.clone().unwrap_or_default();
            let wanted = targets.clone();
            let submission = RunSubmission {
                caller: caller.clone(),
                branch,
                targets,
                git,
                cache,
                expected_plan_hash,
                detach: true,
                force_commit_on_hit: false,
                secrets,
            };
            let RunOutcome { run_id, status, commit, failed_commit, dispatched_units, .. } =
                project.engine.run_with(submission, options, &frozen.compilation).await?;
            let going = matches!(status, RunStatus::Active | RunStatus::Cancelling);
            // Only a repeated request finds a run that is over already. The store knows how that went.
            let known = match going || status == RunStatus::Succeeded && caller.once.is_none() {
                true => None,
                false => project.engine.run_info(&caller, &into, Some(&run_id)).await?,
            };
            if going {
                counts.watch(project.clone(), caller.clone(), into.clone(), run_id.clone());
            } else {
                // Without a record everything was there, which is what a record says of such operations too.
                let all = || {
                    (
                        frozen.compilation.graph.needed(wanted.iter().map(|target| &target.node)).len()
                            as u64,
                        dispatched_units,
                    )
                };
                let of = |known: &RunDetails| (known.info.cached as u64, known.info.leases);
                let (hits, misses) = known.as_ref().map_or_else(all, of);
                counts.ran(&run_id, hits, misses);
            }
            if let Some(known) = known.filter(|_| status != RunStatus::Succeeded) {
                return Ok(known.info);
            }
            let details = RunDetails::new(run_id, &into, status, commit.or(failed_commit));
            Ok(RunInfo { git_sha, run_message, plan_hash, ..details.info })
        };
        complete(self.admitted(work)).await
    }

    /// Repeat what failed. The engine has no detached retry, so this answers when it is over.
    pub(super) async fn retry(&self, caller: Caller, retry: Retry) -> Result<Answer> {
        let Retry { branch, run, workers, only_errors, filter } = retry;
        if workers.is_some_and(|workers| workers.get() > WORKERS) {
            return Err(invalid(format!("a run has up to {WORKERS} workers")));
        }
        let workers = workers.map(|workers| usize::try_from(workers.get())).transpose().map_err(runtime)?;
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
        let caller = self.bound(&caller, &branch).await?;
        let by = caller.clone();
        let counts = self.server.counts(&project.name).unwrap_or_default();
        let work = async move {
            let (on, run_id) = (branch.clone(), of.clone());
            let request = RetryRequest {
                caller: caller.clone(),
                branch,
                run_id,
                only_errors,
                filter,
                new_run: None,
                secrets,
            };
            let RunOutcome { run_id, status, commit, failed_commit, dispatched_units, .. } =
                project.engine.retry_with(request, workers, &frozen.compilation).await?;
            // One that changed nothing leaves no trace in the store.
            let known = project.engine.run_info(&caller, &on, Some(&run_id)).await?;
            let hits = known.as_ref().map_or(0, |known| known.info.cached as u64);
            counts.ran(&run_id, hits, dispatched_units);
            let details =
                known.unwrap_or_else(|| RunDetails::new(run_id, &on, status, commit.or(failed_commit)));
            Ok(record("Run", &RunInfo { retry_of: Some(of), ..details.info })?.into())
        };
        self.change(&by, work).await
    }
}
