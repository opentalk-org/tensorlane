//! Translate an authorized user selection into a private, executable plan.
//! Git and SQLite are synchronous. No transaction spans source binding.
use super::{Project, inputs, predicates, summary};
use crate::owner;
use std::path::Path;
use tl_api::{Plan, PlanSummary, Selection, Target};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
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
        self.authorize(caller)?;
        let active = self.reserve().await?;
        let store = self.store.clone();
        let repository = self.repository.clone();
        let syntax = self.syntax.clone();
        let caller = Caller { principal: caller.principal.clone(), store: caller.store.clone() };
        tokio::task::spawn_blocking(move || {
            let _active = active;
            tokio::runtime::Handle::current().block_on(prepare(&store, &repository, &caller, request, syntax))
        })
        .await
        .map_err(|_| runtime("planning task failed"))?
    }
}

fn compile(
    repo: &GitRepository,
    source: GitVfs,
    cfg: &Manifest,
    locked: bool,
    syntax: tl_lang::PythonSyntax,
    overrides: &Map<String, Preview>,
) -> Result<(Compilation, GitVfs)> {
    if locked && !overrides.is_empty() {
        return Err(invalid("dependency override is incompatible with --locked"));
    }
    let lock = tl_lang::lock(&source, cfg)?;
    if locked {
        tl_lang::verify_lock(&source, cfg, &lock)?;
    }
    let mut deps = Map::new();
    for (alias, pin) in lock.deps {
        deps.insert(alias, Dependency { git: pin.git, revision: GitRevision::parse(&pin.sha)? });
    }
    let source = repo.mount_preview(source, &deps, overrides)?;
    Ok((Frontend::new(tl_sql::validate_view).with_python_syntax(syntax).compile(&source)?, source))
}

pub(super) fn archived(repo: &GitRepository, revision: GitRevision) -> Result<Compilation> {
    let source = repo.at_preview(&Preview::Commit(revision))?;
    let cfg = tl_lang::project_manifest(&source, None)?;
    compile(repo, source, &cfg, false, Default::default(), &Map::new()).map(|(compiled, _)| compiled)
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
    mut request: Plan,
    syntax: tl_lang::PythonSyntax,
) -> Result<PlanSummary>
where
    Store<S>: Catalog,
{
    let repo = GitRepository::open(directory)?;
    let source = repo.at_preview(&request.source)?;
    let mut cfg = tl_lang::project_manifest(&source, request.user_branch.as_deref())?;
    let overrides = std::mem::take(&mut request.overrides);
    let locked = request.locked;
    let selection = resolve(request, &mut cfg)?;
    let (current, source) = compile(&repo, source, &cfg, locked, syntax, &overrides)?;
    let rules = predicates::inspect(selection.cache.as_deref())?;
    // Only historical bindings need the immutable header before we know which
    // nodes to select. Ordinary previews fetch selected metadata with the head.
    let header = if rules.history {
        Some(
            store
                .base(caller, &selection.branch, selection.seed.as_deref(), None, &Default::default())
                .await?,
        )
    } else {
        None
    };
    let mut prior = if let Some(base) = header.as_ref().filter(|b| !b.manifest.id.is_empty()) {
        Some(inputs::historical(&repo, base)?)
    } else {
        None
    };
    let mut names = current.names.clone();
    let snapshot = header.as_ref().map(tl_store::PlanningBase::snapshot);
    let mut bound = PlanRequest::bind(
        current,
        &selection.paths,
        selection.branch.clone(),
        selection.cache.as_deref(),
        prior.as_ref().zip(snapshot.as_ref()),
    )?;
    if let Some((old, snapshot)) = prior.as_mut().zip(snapshot.as_ref()) {
        tl_plan::resolve_historical(snapshot, &old.graph, &mut old.names)?;
    }
    let lookups = rules.bind(&names, prior.as_ref().map(|c| &c.names))?;
    bound.from_ref = selection.seed;
    let selected = bound.base_nodes()?;
    for (alias, dep) in &cfg.deps {
        let required = match &dep.store {
            None | Some(DependencyStore::Enabled(false)) => false,
            Some(DependencyStore::Named(mode)) if mode == "fallback" => false,
            _ => true,
        };
        if required
            && names.tables.iter().any(|(path, t)| {
                path.starts_with(&format!("@{alias}/"))
                    && (selected.contains(&t.row.node)
                        || t.columns.values().any(|r| selected.contains(&r.node)))
            })
        {
            return Err(Error::VersionGone(format!("missing required snapshot for @{alias}")));
        }
    }
    let base = if let Some(mut base) = header {
        store.load_selected(&mut base, &selected).await?;
        base
    } else {
        store.base(caller, &selection.branch, bound.from_ref.as_deref(), None, &selected).await?
    };
    inputs::authorize(&base)?;
    let bindings = inputs::Bindings {
        repo: &repo,
        caller,
        names: &mut names,
        prior: prior.as_ref().map(|p| &p.names),
        source: &source,
        lookups,
    };
    let (plan, head, base) = owner::finish(store, &bound, base, Some(bindings))
        .await
        .map_err(|e| summary::diagnostic(e, &names))?;
    Ok(summary::render(plan, &names, &selection.paths, head, &base.manifest.id))
}
