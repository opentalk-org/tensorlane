//! Translate an authorized user selection into a private, executable plan.
//! Git and SQLite are synchronous. No transaction spans source binding.
mod dependencies;
mod source;
pub(super) use source::{archived, compile, compile_with};
mod retry;
mod target;
use super::{Project, inputs, predicates, summary};
use crate::owner;
use std::ops::ControlFlow;
use target::{Resolved, repeated, resolve};
use tl_api::{Plan, PlanSummary};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::Compilation;
use tl_lang::{DependencyStore, Manifest};
use tl_pack::ArtifactReader;
use tl_plan::PlanRequest;
use tl_repo::{GitRepository, GitVfs};
use tl_run::{Caller, GitRevision, Preview};
use tl_store::{Catalog, Store};

impl<S> Project<S>
where
    Store<S>: Catalog + ArtifactReader + Clone + Send + 'static,
{
    pub async fn plan(&self, caller: &Caller, request: Plan) -> Result<PlanSummary> {
        let Prepared { plan, names, selection, head, seed, .. } =
            self.prepare(caller, Proposal::Current(request, None)).await?;
        let summary = summary::render(plan, &names, &selection.paths, head, &seed);
        Ok(super::access::plan(&caller.scope, summary))
    }

    pub(super) async fn prepare(&self, caller: &Caller, request: Proposal) -> Result<Prepared> {
        match self.bind_proposal(caller, request, false).await? {
            ControlFlow::Continue(prepared) => Ok(prepared),
            ControlFlow::Break(Stopped::Downloads(mount, _)) => {
                Err(Error::VersionGone(format!("run or pull {mount} first, its rows need a local copy")))
            }
            ControlFlow::Break(Stopped::Inputs(_)) => Err(Error::PlanStale),
        }
    }

    /// Ask the owner which local stores this selection uses before opening
    /// any additional sockets. The final plan rechecks the same proposal.
    pub async fn plan_inputs(&self, caller: &Caller, plan: Plan) -> Result<Vec<String>> {
        match self.bind_proposal(caller, Proposal::Current(plan, None), true).await? {
            ControlFlow::Break(Stopped::Inputs(names)) => Ok(names),
            _ => Err(Error::PlanStale),
        }
    }

    pub(super) async fn bind_proposal(
        &self,
        caller: &Caller,
        request: Proposal,
        inputs_only: bool,
    ) -> Result<ControlFlow<Stopped, Prepared>> {
        self.known(caller)?;
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.archives();
        let syntax = self.syntax.clone();
        let caller = caller.clone();
        tokio::task::spawn_blocking(move || {
            let _active = active;
            tokio::runtime::Handle::current().block_on(prepare(
                &store,
                &repository,
                &caller,
                request,
                syntax,
                inputs_only,
            ))
        })
        .await
        .map_err(|_| runtime("planning task failed"))?
    }
}

pub(super) enum Proposal {
    Current(Plan, Option<Option<String>>),
    Retry(tl_api::Retry),
    /// A preview whose `[deps.override]` also names these owner-chosen
    /// checkouts, applied in memory (see `impact.rs`). Never admitted.
    Impact(Plan, Map<String, std::path::PathBuf>),
}

/// Why a proposal ended before it had a plan.
pub(super) enum Stopped {
    Inputs(Vec<String>),
    /// The mount that cannot be planned, and every copy the proposal needs.
    Downloads(String, Map<String, tl_run::Origin>),
}

pub(super) struct Prepared {
    pub downloads: Map<String, tl_run::Origin>,
    /// The presets and targets this was asked for.
    pub asked: Vec<String>,
    pub predicates: tl_store::Predicates,
    pub selection: tl_store::RunSelection,
    pub retry_of: Option<String>,
    pub skipped: Map<tl_graph::NodeId, tl_catalog::FailedAssignment>,
    pub saved: Map<tl_graph::NodeId, Box<tl_catalog::FailedAssignment>>,
    pub plan: tl_plan::ExecutionPlan,
    pub head: tl_store::Head,
    pub repository: GitRepository,
    pub source: GitVfs,
    pub seed: String,
    pub(super) names: tl_graph::SourceMap,
}

pub(super) struct Compiled {
    pub(super) current: Compilation,
    pub(super) source: GitVfs,
    required: dependencies::Required,
}

async fn prepare<S>(
    store: &Store<S>,
    archives: &inputs::Archives,
    caller: &Caller,
    request: Proposal,
    syntax: tl_leaf::PythonSyntax,
    inputs_only: bool,
) -> Result<ControlFlow<Stopped, Prepared>>
where
    Store<S>: Catalog,
{
    let (request, checkouts) = match request {
        Proposal::Impact(plan, checkouts) => (Proposal::Current(plan, None), Some(checkouts)),
        other => (other, None),
    };
    let preview = matches!(&request, Proposal::Current(_, None));
    let mut repo = GitRepository::open(&archives.local)?;
    if let Some(checkouts) = &checkouts {
        repo = repo.overriding(checkouts)?;
    }
    let mut retry_drops = None;
    let mut version_limits = Map::new();
    let mut copies = Map::new();
    let overrides;
    let asked;
    let (selection, locked, compiled, expected, retry) = match request {
        Proposal::Current(mut request, admission) => {
            let source = if admission.is_some() {
                repo.assign_run(&archives.directory, &request.source)?
            } else {
                repo.at_preview(&request.source)?
            };
            let mut cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
            overrides = std::mem::take(&mut request.overrides);
            if !overrides.is_empty() && store.replication_status()? {
                return Err(invalid("local dependency overrides require a local destination"));
            }
            let mut locked = request.locked;
            asked = request.selection.target.items();
            let selection = resolve(request, &mut cfg)?;
            caller.scope.branch(&selection.branch)?;
            if let Some(from) = &selection.seed {
                caller.scope.branch(from)?;
            }
            if admission.is_some() && repo.bare() && cfg.project.protected(&selection.branch) {
                if !overrides.is_empty() || matches!(source.preview(), Preview::Tree(_)) {
                    return Err(invalid("protected branch requires a clean Git revision"));
                }
                locked = true;
            }
            let compiled = compile(&repo, source, &cfg, locked, Some(syntax), &overrides)?;
            (selection, locked, compiled, admission.flatten(), None)
        }
        Proposal::Impact(..) => unreachable!("converted to a preview above"),
        Proposal::Retry(mut request) => {
            let tl_store::FailedRun { git, selection: archive, stats } =
                store.failed_run(&request.branch, request.run.as_deref())?;
            let stats = stats.unwrap_or_default();
            let retry = retry::select(&mut request, &git.run_id, stats.failures, stats.failed_rows)?;
            overrides = archive.overrides;
            if git.deps_overridden == overrides.is_empty()
                || repo.run(&git.run_id).ok().as_ref() != Some(&git)
            {
                return Err(Error::VersionGone("missing archived Git run or dependency pins".into()));
            }
            // Consumers find the results by the revision that a clean attempt ran.
            let revision = git.base_git_sha.as_ref().filter(|_| !git.dirty_worktree).unwrap_or(&git.git_sha);
            let source = repo.at_preview(&Preview::Commit(GitRevision::parse(revision)?))?;
            let cfg = tl_lang::project_manifest(&source, None)?;
            let mut compiled = compile_with(
                &repo,
                source,
                &cfg,
                archive.locked,
                Some(syntax),
                &overrides,
                Some((&archives.directory, &archive.copies)),
            )?;
            if !compiled.current.names.historical.is_empty() {
                version_limits = archive.version_limits;
                inputs::restrict(&mut compiled.current.names, &version_limits)?;
                compiled.current = tl_plan::restore_versions(compiled.current, &archive.versions)?;
            }
            caller.scope.branch(&request.branch)?;
            asked = repeated(&caller.scope, &archive.paths, &cfg)?;
            copies = archive.copies;
            retry_drops = Some(archive.auto_drops);
            let selection =
                Resolved { paths: archive.paths, branch: request.branch, cache: archive.cache, seed: None };
            (selection, archive.locked, compiled, None, Some(retry))
        }
    };
    let Compiled { current, source, required } = compiled;
    let previous = retry.as_ref().map(|r| &r.run_id);
    let rules = predicates::inspect(selection.cache.as_deref(), &current.names)?;
    // Only historical bindings need the immutable header before we know which
    // nodes to select. Ordinary previews fetch selected metadata with the head.
    let header = if rules.history {
        Some(
            store
                .base(caller, &selection.branch, selection.seed.as_deref(), previous, &Default::default())
                .await?,
        )
    } else {
        None
    };
    let prior = if let Some(base) = header.as_ref().filter(|b| !b.manifest.id.is_empty()) {
        Some(inputs::historical(archives, inputs::authorize(base)?)?.current)
    } else {
        None
    };
    let mut archived = prior.as_ref().map(|old| old.names.clone());
    if let (Some(old), Some(names), Some(header)) = (&prior, &mut archived, &header) {
        tl_plan::resolve_historical(&header.snapshot(), &old.graph, names)?;
    }
    let bind = |current: Compilation, header: Option<&tl_store::PlanningBase>| -> Result<_> {
        let names = current.names.clone();
        let snapshot = header.map(tl_store::PlanningBase::snapshot);
        let mut bound = PlanRequest::bind(
            current,
            &selection.paths,
            selection.branch.clone(),
            selection.cache.as_deref(),
            prior.as_ref().zip(snapshot.as_ref()),
        )?;
        let lookups = rules.bind(&names, archived.as_ref(), &mut bound)?;
        dependencies::select(&required, &names, &mut bound)?;
        bound.from_ref = selection.seed.clone();
        (bound.retry, bound.expected_plan_hash) = (retry.clone(), expected.clone());
        Ok((bound, names, lookups))
    };
    let has_slots = !current.names.historical.is_empty();
    let (mut bound, mut names, mut lookups) = bind(current, header.as_ref())?;
    if inputs_only {
        return Ok(ControlFlow::Break(Stopped::Inputs(
            overrides.into_keys().filter(|alias| bound.origins.contains(&format!("@{alias}/"))).collect(),
        )));
    }
    // A selected historical input needs the immutable base header first.
    // The catalog must never see a proposal-local version slot.
    let versions = if has_slots { bound.selected_versions()? } else { Default::default() };
    if has_slots && versions.references.is_empty() {
        let current = bound.bind_versions(names, Map::new())?;
        (bound, names, lookups) = bind(current, header.as_ref())?;
    }
    let deferred = header.is_some() || !versions.references.is_empty();
    let mut base = match header {
        Some(base) => base,
        None => {
            let ids = if deferred { Set::new() } else { bound.base_nodes()? };
            store.base(caller, &selection.branch, bound.from_ref.as_deref(), previous, &ids).await?
        }
    };
    inputs::authorize(&base)?;
    if !preview && base.manifest.status == "tracked" {
        return Err(Error::VersionGone("missing materialized inputs for run".into()));
    }
    if !versions.references.is_empty() {
        let pins =
            inputs::resolve(store, archives, caller, (&base, archived.as_ref()), &bound, &names, versions)
                .await?;
        version_limits = pins.limits;
        inputs::restrict(&mut names, &version_limits)?;
        let current = bound.bind_versions(names, pins.targets)?;
        (bound, names, lookups) = bind(current, Some(&base))?;
    }
    if deferred {
        store.load_selected(&mut base, &bound.base_nodes()?).await?;
    }
    if base.manifest.offline.is_some() && bound.cache.is_empty() {
        for (id, node) in &base.manifest.nodes {
            if node.origin.is_some()
                && bound.graph.nodes.get(id).is_some_and(|op| {
                    op.op_hash == node.canonical_op_hash
                        && op.inputs.is_empty()
                        && op.secret_names().is_empty()
                        && op.actors.is_empty()
                })
            {
                base.imports.insert(id.clone(), node.clone());
            }
        }
    }
    if let Some(mount) =
        dependencies::bind(store, &required, &names, &bound, &mut base, &mut copies, &lookups)?
    {
        return Ok(ControlFlow::Break(Stopped::Downloads(mount, base.downloads)));
    }
    base.pricing.retry_drops = retry_drops;
    let bindings = inputs::Bindings { names: &mut names, source: &source, lookups, archives };
    let (mut plan, head, base) = owner::finish(store, &bound, base, Some(bindings))
        .await
        .map_err(|e| summary::diagnostic(e, &names))?;
    if preview {
        summary::egress(store, &base, &mut plan)?;
    }
    if let Some(retry) = retry.as_ref().filter(|r| r.only_errors) {
        retry::validate(&mut plan, retry)?;
    }
    let versions = plan
        .resolved
        .nodes
        .values()
        .filter_map(|s| s.version.as_ref())
        .flat_map(|v| v.sites.iter().map(|site| (*site, (v.source.clone(), v.commit.clone()))))
        .collect();
    let predicates = rules.sources(archived.as_ref())?;
    if !preview && retry.is_none() && base.downloads.is_empty() && !overrides.is_empty() {
        source.retain_overrides(&archives.directory, &overrides)?;
    }
    Ok(ControlFlow::Continue(Prepared {
        downloads: base.downloads,
        asked,
        predicates,
        retry_of: retry.as_ref().map(|r| r.run_id.clone()),
        saved: plan.saved_rows(retry.as_ref())?,
        skipped: retry
            .map(|r| r.failed.into_iter().filter(|(id, _)| r.skipped.contains(id)).collect())
            .unwrap_or_default(),
        selection: tl_store::RunSelection {
            overrides,
            auto_drops: plan.report.auto_drops.clone(),
            copies,
            paths: selection.paths,
            cache: selection.cache,
            locked,
            versions,
            version_limits,
        },
        plan,
        names,
        head,
        seed: base.manifest.id.clone(),
        repository: repo,
        source,
    }))
}
