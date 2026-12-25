//! A failed run keeps the immutable selection and original seed. Only
//! whole accepted assignments can be candidates for reuse on a retry.
use super::publication;
use crate::Store;
use tl_catalog::{Completion, ProbeResult, ProbeSpec, Recovery};
use tl_core::{Error, Result, invalid, repo_path};
use tl_db::{Relation, Transaction, encode};
use tl_graph::{InputSpec, OpKind, OpNode};
use tl_history::{Certificate, Commit, entry_key, seal_source};
use tl_owner::{Fence, Head, Run, RunSelection, RunStats, check_head};
use tl_run::{Answer, CommitId, GitRun, Once};

/// Active runs must publish the same historical views they were admitted
/// with. For full hits admission and publication are the same transaction.
pub(super) fn verify_limits(
    tx: &dyn Transaction,
    run: &Run,
    manifest: &tl_owner::CommitManifest,
) -> Result<()> {
    if manifest.version_limits.keys().any(|k| !manifest.versions.contains_key(k)) {
        return Err(Error::PlanStale);
    }
    if manifest.git.deps_overridden == manifest.overrides.is_empty() {
        return Err(Error::PlanStale);
    }
    if (!manifest.versions.is_empty() || manifest.git.deps_overridden)
        && let Some(key) = &run.selection
    {
        let selected: RunSelection = tl_owner::load_record(tx, key)?;
        if selected.version_limits != manifest.version_limits || selected.overrides != manifest.overrides {
            return Err(Error::PlanStale);
        }
    }
    Ok(())
}

pub(super) fn remember(tx: &dyn Transaction, branch: &str, run: &str) -> Result<()> {
    tx.put(Relation::Authority, &format!("failed:{branch}"), &run)
}

impl<S> Store<S> {
    /// Resolve latest failure once. Require the exact failed ref as well
    /// as the durable terminal record, including after a restart.
    pub fn failed_run(&self, branch: &str, id: Option<&str>) -> Result<tl_owner::FailedRun> {
        repo_path(branch)?;
        self.owner.read(|tx, f| {
            let id = match id {
                Some(id) => id.to_owned(),
                None => tx
                    .get(Relation::Authority, &format!("failed:{branch}"))?
                    .ok_or_else(|| Error::NotFound("no failed run on this branch".into()))?,
            };
            repo_path(&id)?;
            let saved = publication::retry(tx, &id, f.term())?;
            if saved.git.run_id != id
                || saved.head.branch != branch
                || saved.head.authorization != f.authorization()
            {
                return Err(Error::PermissionDenied("run outside branch scope".into()));
            }
            let Some((_, tl_owner::Publication::FailedRef { commit: key, .. })) = saved.outcome else {
                return Err(Error::PlanStale);
            };
            let header = Commit::load(tx, &key)?.header;
            if !matches!(header.status.as_str(), "failed" | "partial")
                || header.git != saved.git
                || header.branch != branch
            {
                return Err(invalid("expected a failed or partial run"));
            }
            let key =
                saved.selection.ok_or_else(|| Error::VersionGone("missing archived selection".into()))?;
            Ok(tl_owner::FailedRun {
                git: saved.git,
                selection: tl_owner::load_record(tx, &key)?,
                stats: header.stats,
            })
        })
    }

    pub fn begin_run(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        plan: Option<(&str, usize)>,
    ) -> Result<()> {
        let stats =
            plan.map(|(hash, cached)| RunStats { plan_hash: hash.into(), cached, ..Default::default() });
        self.start_run(head, git, seed, stats, None, std::iter::empty(), None).map(drop)
    }

    /// Seal uninitialized editable roots in the admission transaction.
    /// No payload or worker is needed for an empty table.
    #[allow(clippy::too_many_arguments)]
    pub fn admit_run<'a>(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        stats: RunStats,
        selection: &RunSelection,
        initial: impl Iterator<Item = (usize, &'a OpNode)>,
        once: Option<&Once>,
    ) -> Result<Vec<(usize, Completion)>> {
        self.start_run(head, git, seed, Some(stats), Some(selection), initial, once)
    }

    #[allow(clippy::too_many_arguments)]
    fn start_run<'a>(
        &self,
        head: &Head,
        git: &GitRun,
        seed: Option<CommitId>,
        stats: Option<RunStats>,
        selection: Option<&RunSelection>,
        initial: impl Iterator<Item = (usize, &'a OpNode)>,
        once: Option<&Once>,
    ) -> Result<Vec<(usize, Completion)>> {
        self.owner.write(|tx, f| {
            check_head(tx, f, head)?;
            let base = seed.as_deref().map(|id| Commit::load(tx, id)).transpose()?;
            if tx.lookup(Relation::Run, &git.run_id)?.is_some() {
                return Err(invalid("run already registered"));
            }
            let mut run = Run::register(tx, head, git, seed)?;
            if let Some(selected) = selection {
                let key = tl_owner::save_record(tx, &encode(selected)?)?;
                if let Some(previous) = stats.as_ref().and_then(|s| s.retry_of.as_ref()) {
                    let prior = publication::retry(tx, previous, f.term())?;
                    if prior.seed != run.seed
                        || prior.selection.as_ref() != Some(&key)
                        || prior.head.branch != head.branch
                        || !repeats(git, &prior.git)
                    {
                        return Err(Error::PlanStale);
                    }
                    run.accepted = prior.accepted;
                    run.temporary = prior.temporary;
                    run.patched = prior.patched;
                }
                run.selection = Some(key);
            }
            run.stats = stats;
            tx.save(Relation::Authority, &format!("active:{}", git.run_id), &[])?;
            let mut completions = Vec::new();
            for (index, op) in initial {
                if !matches!(op.kind, OpKind::Input(InputSpec::Editable))
                    || !op.inputs.is_empty()
                    || op.outputs.len() != 1
                    || base.as_ref().map(|c| c.entry(tx, &op.id)).transpose()?.flatten().is_some()
                {
                    return Err(Error::PlanStale);
                }
                let schema =
                    op.outputs.get("").filter(|fields| !fields.is_empty()).ok_or(Error::PlanStale)?;
                let root = tl_table::Table::create_empty(tx, &op.id, schema)?;
                let proof = seal_source(tx, f, &op.id, &root)?;
                if run.initial.insert(op.id.clone(), proof.execution.clone()).is_some() {
                    return Err(Error::PlanStale);
                }
                completions.push((index, proof));
            }
            tx.put(Relation::Run, &git.run_id, &run)?;
            if let Some(once) = once {
                tl_owner::record_answer(tx, once, Answer::Run(git.run_id.clone()))?;
            }
            Ok(completions)
        })
    }
}

pub(super) fn recover(
    tx: &dyn Transaction,
    fence: &Fence,
    spec: &ProbeSpec,
    result: &mut ProbeResult,
) -> Result<()> {
    let Some(id) = &spec.retry else { return Ok(()) };
    let run = publication::retry(tx, id, fence.term())?;
    accepted(tx, fence, &run, spec, result)?;
    for node in &spec.nodes {
        if let Some(key) = run.progress.get(tx, &entry_key(node))? {
            let mut saved: Recovery = tl_owner::load_page(tx, &key)?;
            if saved.checked_epoch != result.epoch || saved.remaining.generation != result.epoch {
                if saved.checked_epoch > result.epoch || saved.remaining.generation > result.epoch {
                    return Err(Error::VersionGone("recovery generation expired".into()));
                }
                tl_owner::verify_selection(tx, &saved.remaining)?;
                let cert = Certificate::by_execution(tx, fence, node, &saved.execution)?;
                if cert.proof.available.len() != cert.proof.ports.len() {
                    return Err(Error::VersionGone("recovery generation expired".into()));
                }
                saved.checked_epoch = result.epoch;
                saved.remaining.generation = result.epoch;
            }
            result.recovered.insert(node.clone(), saved);
        }
    }
    Ok(())
}

/// Whether a retry ran the source of `prior`. A clean attempt names the commit
/// it was checked out from, a dirty one exists only as its own run commit.
fn repeats(git: &GitRun, prior: &GitRun) -> bool {
    let source = if prior.dirty_worktree { Some(&prior.git_sha) } else { prior.base_git_sha.as_ref() };
    git.dirty_worktree == prior.dirty_worktree && git.base_git_sha.as_ref() == source
}

fn accepted(
    tx: &dyn Transaction,
    f: &Fence,
    run: &Run,
    spec: &ProbeSpec,
    result: &mut ProbeResult,
) -> Result<()> {
    if run.accepted.is_empty() && run.temporary.is_empty() {
        return Ok(());
    }
    for (node, operation) in &spec.retry_ops {
        let id = entry_key(node);
        let (key, temporary) = if let Some(key) = run.accepted.get(tx, &id)? {
            (key, false)
        } else if let Some(key) = run.temporary.get(tx, &id)? {
            (key, true)
        } else {
            continue;
        };
        let mut saved = Certificate::by_execution(tx, f, node, &key)?;
        saved.executed_by(operation)?;
        if temporary {
            // Recover only the projection a sealed descendant observed.
            // Even another run retaining the same content grants no payload.
            saved.proof.available.clear();
        } else if saved.proof.ports.len() != saved.proof.available.len() {
            return Err(Error::VersionGone("missing accepted output".into()));
        }
        if let Some(key) = run.patched.get(tx, &id)?
            && let Some(patched) = refreshed(tx, tl_owner::load_record(tx, &key)?, result.epoch)?
        {
            result.patched.insert(node.clone(), patched);
        }
        result.accepted.insert(node.clone(), saved.proof);
    }
    Ok(())
}

/// Selections name the epoch they were verified in. After an eviction each
/// one is verified again, and `None` means that one is no longer usable.
fn refreshed(
    tx: &dyn Transaction,
    mut patched: tl_catalog::Patched,
    epoch: u64,
) -> Result<Option<tl_catalog::Patched>> {
    let changes = patched
        .changes
        .values_mut()
        .flat_map(|c| std::iter::once(&mut c.selection).chain(c.columns.values_mut()));
    for index in patched.mask.iter_mut().chain(changes) {
        if index.generation == epoch {
            continue;
        }
        match tl_owner::verify_selection(tx, index) {
            Ok(()) if index.generation < epoch => index.generation = epoch,
            Ok(()) | Err(Error::VersionGone(_) | Error::PlanStale) => return Ok(None),
            Err(e) => return Err(e),
        }
    }
    Ok(Some(patched))
}
