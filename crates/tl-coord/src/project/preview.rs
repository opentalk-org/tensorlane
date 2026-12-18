//! Translate an authorized user selection into a private, executable plan.
//! Git and SQLite are synchronous. No transaction spans source binding.
use super::{Project, inputs, predicates, summary};
use crate::owner;
use std::path::{Path, PathBuf};
use tl_api::{Plan, PlanSummary, Selection, Target};
use tl_core::{Error, Map, Result, Set, invalid, repo_path, runtime};
use tl_graph::Compilation;
use tl_lang::{DependencyStore, Frontend, Manifest};
use tl_plan::PlanRequest;
use tl_repo::{Dependency, GitRepository, GitVfs};
use tl_run::{Caller, GitRevision, Preview};
use tl_store::{ArtifactReader, Catalog, Store};

impl<S> Project<S>
where
    Store<S>: Catalog + ArtifactReader + Clone + Send + 'static,
{
    pub async fn plan(&self, caller: &Caller, request: Plan) -> Result<PlanSummary> {
        let Prepared { plan, names, selection, head, seed, .. } =
            self.prepare(caller, Proposal::Current(request, None)).await?;
        Ok(summary::render(plan, &names, &selection.paths, head, &seed))
    }

    pub(super) async fn prepare(&self, caller: &Caller, request: Proposal) -> Result<Prepared> {
        self.authorize(caller)?;
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.repository.clone();
        let syntax = self.syntax.clone();
        let local = self.store_directory.clone();
        let caller = Caller { principal: caller.principal.clone(), store: caller.store.clone() };
        tokio::task::spawn_blocking(move || {
            let _active = active;
            tokio::runtime::Handle::current().block_on(prepare(
                &store,
                &repository,
                &caller,
                request,
                syntax,
                local,
            ))
        })
        .await
        .map_err(|_| runtime("planning task failed"))?
    }
}

pub(super) enum Proposal {
    Current(Plan, Option<Option<String>>),
    Retry(tl_api::Retry),
}

pub(super) struct Prepared {
    pub selection: tl_store::RunSelection,
    pub retry_of: Option<String>,
    pub plan: tl_plan::ExecutionPlan,
    pub head: tl_store::Head,
    pub repository: GitRepository,
    pub source: GitVfs,
    pub seed: String,
    names: tl_graph::SourceMap,
}

pub(super) struct Compiled {
    pub(super) current: Compilation,
    pub(super) source: GitVfs,
    required: Set<String>,
}

fn dependencies(pins: tl_lang::Lock) -> Result<Map<String, Dependency>> {
    pins.deps
        .into_iter()
        .map(|(alias, pin)| Ok((alias, Dependency { git: pin.git, revision: GitRevision::parse(&pin.sha)? })))
        .collect()
}

fn required_stores(prefix: &str, cfg: &Manifest, required: &mut Set<String>) {
    for (alias, dep) in &cfg.deps {
        match &dep.store {
            None | Some(DependencyStore::Enabled(false)) => continue,
            Some(DependencyStore::Named(mode)) if mode == "fallback" => continue,
            _ => {
                required.insert(format!("{prefix}@{alias}/"));
            }
        }
    }
}

pub(super) fn compile(
    repo: &GitRepository,
    source: GitVfs,
    cfg: &Manifest,
    locked: bool,
    syntax: Option<tl_lang::PythonSyntax>,
    overrides: &Map<String, Preview>,
) -> Result<Compiled> {
    if locked && !overrides.is_empty() {
        return Err(invalid("dependency override is incompatible with --locked"));
    }
    let lock = tl_lang::lock(&source, cfg)?;
    if locked {
        tl_lang::verify_lock(&source, cfg, &lock)?;
    }
    let mut required = Set::new();
    required_stores("", cfg, &mut required);
    let source = repo.mount_preview(source, &dependencies(lock)?, overrides, |prefix, view| {
        let (cfg, pins) = tl_lang::project_pins(view, locked)?;
        required_stores(prefix, &cfg, &mut required);
        dependencies(pins)
    })?;
    let mut frontend = Frontend::new(tl_sql::validate_view);
    let current = match syntax {
        Some(syntax) => frontend.with_python_syntax(syntax).compile_proposal(&source)?,
        None => frontend.compile_proposal(&source)?,
    };
    Ok(Compiled { current, source, required })
}

pub(super) fn archived(repo: &GitRepository, revision: GitRevision) -> Result<Compilation> {
    let source = repo.at_preview(&Preview::Commit(revision))?;
    let cfg = tl_lang::project_manifest(&source, None)?;
    compile(repo, source, &cfg, false, None, &Map::new()).map(|c| c.current)
}

struct Resolved {
    paths: Vec<String>,
    branch: String,
    cache: Option<String>,
    seed: Option<String>,
}

fn resolve(request: Plan, cfg: &mut Manifest) -> Result<Resolved> {
    let Selection { target, from_ref, cache } = request.selection;
    let (paths, branch, preset) = match target {
        Target::File { path, names } => {
            repo_path(&path)?;
            if !path.ends_with(".tlane") || names.iter().any(|n| n.is_empty() || n.contains(':')) {
                return Err(invalid("expected a .tlane file and optional table or column names"));
            }
            let bytes = (path.len() + 1)
                .saturating_mul(names.len())
                .saturating_add(names.iter().map(String::len).sum::<usize>());
            if bytes > tl_api::FRAME_BYTES {
                return Err(invalid("expanded target names exceed the selection budget"));
            }
            let paths = if names.is_empty() {
                vec![path]
            } else {
                names.iter().map(|name| format!("{path}:{name}")).collect()
            };
            (paths, None, None)
        }
        Target::Preset(name) => {
            let preset =
                cfg.run.remove(&name).ok_or_else(|| invalid(format!("unknown run preset {name}")))?;
            (preset.targets, preset.branch, preset.cache)
        }
    };
    let branch =
        request.branch.or(branch).or(request.local_branch).unwrap_or_else(|| cfg.project.branch.clone());
    if !tl_lang::valid_reference(&branch) || branch.starts_with("failed/") {
        return Err(invalid("expected a valid data branch"));
    }
    if let Some(name) = &from_ref {
        if name.contains(':') {
            return Err(Error::NotFound("no matching fetched project for --from".into()));
        }
        if !tl_lang::valid_reference(name) || name.starts_with("failed/") {
            return Err(invalid("expected a successful branch or commit for --from"));
        }
    }
    Ok(Resolved { paths, branch, cache: cache.or(preset), seed: from_ref })
}

async fn prepare<S>(
    store: &Store<S>,
    directory: &Path,
    caller: &Caller,
    request: Proposal,
    syntax: tl_lang::PythonSyntax,
    local: PathBuf,
) -> Result<Prepared>
where
    Store<S>: Catalog,
{
    let repo = GitRepository::open(directory)?;
    let mut retry_drops = None;
    let mut version_limits = Map::new();
    let (selection, locked, compiled, expected, retry) = match request {
        Proposal::Current(mut request, admission) => {
            let source = if admission.is_some() {
                repo.assign_run(&local, &request.source)?
            } else {
                repo.at_preview(&request.source)?
            };
            let mut cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
            let overrides = std::mem::take(&mut request.overrides);
            let locked = request.locked;
            let selection = resolve(request, &mut cfg)?;
            let compiled = compile(&repo, source, &cfg, locked, Some(syntax), &overrides)?;
            (selection, locked, compiled, admission.flatten(), None)
        }
        Proposal::Retry(request) => {
            let tl_store::FailedRun { git, selection: archive, failed } =
                store.failed_run(&request.branch, request.run.as_deref())?;
            if let Some(filter) = request.filter.as_deref()
                && !tl_sql::constant_predicate(filter)?
            {
                return Err(invalid("retry filter excludes all failed work"));
            }
            if git.deps_overridden || repo.run(&git.run_id).ok().as_ref() != Some(&git) {
                return Err(Error::VersionGone("missing archived Git run or dependency pins".into()));
            }
            let source = repo.at_preview(&Preview::Commit(GitRevision::parse(&git.git_sha)?))?;
            let cfg = tl_lang::project_manifest(&source, None)?;
            let mut compiled = compile(&repo, source, &cfg, archive.locked, Some(syntax), &Map::new())?;
            if !compiled.current.names.historical.is_empty() {
                version_limits = archive.version_limits;
                inputs::restrict(&mut compiled.current.names, &version_limits)?;
                compiled.current = tl_plan::restore_versions(compiled.current, &archive.versions)?;
            }
            retry_drops = Some(archive.auto_drops);
            let selection =
                Resolved { paths: archive.paths, branch: request.branch, cache: archive.cache, seed: None };
            let retry = tl_plan::RetrySpec {
                run_id: git.run_id,
                only_errors: request.only_errors,
                filter: None,
                failed,
            };
            (selection, archive.locked, compiled, None, Some(retry))
        }
    };
    let Compiled { current, source, required } = compiled;
    let previous = retry.as_ref().map(|r| &r.run_id);
    let rules = predicates::inspect(selection.cache.as_deref())?;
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
        Some(inputs::historical(&repo, inputs::authorize(base)?)?)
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
        let lookups = rules.bind(&names, archived.as_ref(), &mut bound.origins)?;
        bound.from_ref = selection.seed.clone();
        bound.retry = retry.clone();
        bound.expected_plan_hash = expected.clone();
        // A local and a mounted occurrence can share the same logical value.
        if let Some(mount) = required.intersection(&bound.origins).next() {
            return Err(Error::VersionGone(format!(
                "missing required snapshot for {}",
                mount.trim_end_matches('/')
            )));
        }
        Ok((bound, names, lookups))
    };
    let has_slots = !current.names.historical.is_empty();
    let (mut bound, mut names, mut lookups) = bind(current, header.as_ref())?;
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
    if !versions.references.is_empty() {
        let pins =
            inputs::resolve(store, &repo, caller, (&base, archived.as_ref()), &bound, &names, versions)
                .await?;
        version_limits = pins.limits;
        inputs::restrict(&mut names, &version_limits)?;
        let current = bound.bind_versions(names, pins.targets)?;
        (bound, names, lookups) = bind(current, Some(&base))?;
    }
    if deferred {
        store.load_selected(&mut base, &bound.base_nodes()?).await?;
    }
    base.pricing.retry_drops = retry_drops;
    let bindings = inputs::Bindings { names: &mut names, source: &source, lookups };
    let (plan, head, base) = owner::finish(store, &bound, base, Some(bindings))
        .await
        .map_err(|e| summary::diagnostic(e, &names))?;
    if retry.as_ref().is_some_and(|r| r.only_errors)
        && (plan.stages.is_empty()
            || plan.stages.iter().any(|s| !matches!(s.row_filter, tl_work::RowFilter::All)))
    {
        return Err(invalid("retry requires a verified failure selection for every outstanding assignment"));
    }
    let versions = plan
        .resolved
        .nodes
        .values()
        .filter_map(|s| s.version.as_ref())
        .flat_map(|v| v.sites.iter().map(|site| (*site, (v.source.clone(), v.commit.clone()))))
        .collect();
    Ok(Prepared {
        retry_of: retry.map(|r| r.run_id),
        selection: tl_store::RunSelection {
            auto_drops: plan.report.auto_drops.clone(),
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
    })
}
