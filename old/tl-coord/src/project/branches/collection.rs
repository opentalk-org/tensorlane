//! `tl gc` and its policy, shared by the CLI and the Workbench. The
//! Workbench preview runs this same code as a dry run, optionally under a
//! proposed policy that is never stored.
use super::{
    super::{inputs::Archives, online::OnlineState, run::ADMISSIONS, streaming::StreamingState},
    superseded::{Codes, superseded},
};
use std::{
    cell::{Cell, RefCell},
    sync::Arc,
};
use tl_api::Change;
use tl_core::{Error, Result, invalid, runtime};
use tl_pack::ArtifactReader;
use tl_store::{References, Retirement, Store, StreamingStore};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Parse a `tl gc --config set` body: known fields only, valid prices and
/// explicit branch and tag names.
pub fn parse_policy(body: &str) -> Result<tl_run::GcPolicy> {
    let policy: tl_run::GcPolicy =
        serde_json::from_str(body).map_err(|e| invalid(format!("invalid GC policy: {e}")))?;
    let fields = serde_json::to_value(&policy).map_err(tl_core::runtime)?;
    let input: serde_json::Value = serde_json::from_str(body).map_err(tl_core::runtime)?;
    if input.as_object().is_none_or(|map| map.keys().any(|key| fields.get(key).is_none())) {
        return Err(invalid("unknown GC policy field"));
    }
    if policy
        .protect_branches
        .iter()
        .chain(&policy.protect_tags)
        .any(|name| !tl_lang::valid_reference(name) || name.starts_with("failed/"))
    {
        return Err(invalid("expected explicit branch and tag names"));
    }
    policy.validate()?;
    Ok(policy)
}

pub(super) struct Request {
    pub branch: String,
    pub dry_run: bool,
    pub target: Option<String>,
    /// A policy to preview instead of the stored one (dry runs only).
    pub proposed: Option<tl_run::GcPolicy>,
    /// The daily cleanup of a policy with `auto`, not a person.
    pub scheduled: bool,
    pub stamp: Option<u64>,
    pub brief: bool,
    pub now: u64,
    pub admissions: Arc<Semaphore>,
}

impl Request {
    /// Withdrawing an output makes every plan stale, so none may be between
    /// planning and running. Hold this for one page: starting runs go first
    /// when it is released, and the next page then stops the cleanup.
    fn alone(&self) -> Result<OwnedSemaphorePermit> {
        let all = u32::try_from(ADMISSIONS).map_err(runtime)?;
        let alone = self.admissions.clone().try_acquire_many_owned(all);
        alone.map_err(|_| invalid("a run is active, and cleaning up needs the store to itself"))
    }
}

/// The reason, then the execution, port and bytes of an output.
type Chosen = (&'static str, (String, String), u64);

/// What a collection has done so far. A real one can stop halfway: a run
/// starts, a reader holds a generation, deletion fails. Whatever it withdrew
/// by then stays withdrawn, so it is recorded whether or not the rest ran.
#[derive(Default)]
struct Progress {
    /// Outputs chosen for withdrawal.
    chosen: RefCell<Vec<Chosen>>,
    expired_runs: RefCell<Vec<String>>,
    expired_failures: Cell<u64>,
    protected: Cell<bool>,
    reclaimable_bytes: Cell<u64>,
    /// Outputs the policy selects, and their bytes.
    selected: Cell<(u64, u64)>,
    swept_blobs: Cell<u64>,
    deleted_bytes: Cell<u64>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn collect<S>(
    store: &Store<S>,
    streaming: &StreamingState,
    online: &OnlineState,
    repository: &Archives,
    codes: &Codes,
    cleanup: Option<&tl_store::Cleanup>,
    principal: &str,
    request: Request,
    send: &dyn Fn(Change) -> Result<()>,
) -> Result<()>
where
    Store<S>: ArtifactReader + References + Retirement + StreamingStore,
{
    let now = request.now;
    let stamp = store.collector().accounting_stamp()?.0;
    if request.stamp.is_some_and(|shown| shown != stamp) {
        return Err(invalid("the store changed since this preview; preview again before collecting"));
    }
    if request.proposed.is_some() && request.target.is_some() {
        return Err(invalid("preview either a policy or a drop"));
    }
    let retired_bytes = store.retired_bytes()?;
    // A Workbench preview evaluates a proposed policy with the same code;
    // a real collection always applies the stored one.
    let policy = match &request.proposed {
        Some(policy) if request.dry_run => policy.clone(),
        Some(_) => return Err(invalid("a proposed GC policy can only be previewed")),
        None => store.collector().gc_policy(None)?,
    };
    if request.scheduled && !policy.auto {
        return Ok(());
    }
    let automatic = !matches!(policy.eviction, tl_run::Eviction::Manual);
    if !request.dry_run && cleanup.is_none() && (retired_bytes != 0 || request.target.is_some() || automatic)
    {
        return Err(invalid("provider lacks generation-specific deletion"));
    }
    let done = Progress::default();
    let outcome = apply(store, streaming, repository, codes, cleanup, &request, &policy, now, &done, send);
    if !request.dry_run {
        online.telemetry.record_gc_reclaimed(match done.deleted_bytes.get() {
            0 => done.swept_blobs.get(),
            deleted => deleted,
        });
        let failed = outcome.as_ref().err().map(|error| match error {
            Error::PlanStale => "the store changed meanwhile".into(),
            error => error.to_string(),
        });
        let recorded = record(store, principal, &request, &policy, now, retired_bytes, &done, failed);
        // The first failure is the one to report.
        outcome.and(recorded)?;
    } else {
        outcome?;
    }
    send(Change::Collection {
        dry_run: request.dry_run,
        target: request.target,
        protected: done.protected.get(),
        retired_bytes,
        expired_failures: done.expired_failures.get(),
        reclaimable_bytes: done.reclaimable_bytes.get().saturating_add(done.swept_blobs.get()),
        deleted_bytes: done.deleted_bytes.get(),
        selected: done.selected.get().0,
        selected_bytes: done.selected.get().1,
        stamp,
    })
}

#[allow(clippy::too_many_arguments)]
fn apply<S>(
    store: &Store<S>,
    streaming: &StreamingState,
    repository: &Archives,
    codes: &Codes,
    cleanup: Option<&tl_store::Cleanup>,
    request: &Request,
    policy: &tl_run::GcPolicy,
    now: u64,
    done: &Progress,
    send: &dyn Fn(Change) -> Result<()>,
) -> Result<()>
where
    Store<S>: ArtifactReader + References + Retirement + StreamingStore,
{
    let dry_run = request.dry_run;
    if let Some(path) = &request.target {
        let _alone = (!dry_run).then(|| request.alone()).transpose()?;
        withdraw_table(store, repository, &request.branch, path, dry_run, done)?;
    } else if !matches!(policy.eviction, tl_run::Eviction::Manual) {
        let old = superseded(store, repository, codes, policy, now)?;
        let mut alone = None;
        let bytes = store.collector().collect(policy, &old, dry_run, |page, remaining| {
            drop(alone.take());
            if !dry_run {
                alone = Some(request.alone()?);
            }
            let decisions = tl_gc::plan_automatic_page(policy, now, remaining, page)?;
            for (item, (selected, reason)) in page.iter().zip(&decisions) {
                if *selected {
                    let (count, bytes) = done.selected.get();
                    done.selected.set((count + 1, bytes.saturating_add(item.bytes)));
                }
                if *selected && !dry_run {
                    let output = (item.execution.clone(), item.port.clone());
                    done.chosen.borrow_mut().push((tl_gc::eviction_reason(reason)?, output, item.bytes));
                }
                if request.brief {
                    continue;
                }
                send(Change::Candidate {
                    execution: item.execution.clone(),
                    port: item.port.clone(),
                    bytes: item.bytes,
                    rebuild_usd: item.rebuild_usd,
                    break_even_days: item.break_even_days,
                    selected: *selected,
                    reason: (*reason).into(),
                    eligible_at: tl_gc::eligible_at(policy, item),
                })?;
            }
            Ok(decisions.into_iter().map(|(selected, _)| selected).collect())
        })?;
        done.reclaimable_bytes.set(bytes);
    }
    if request.target.is_none() && policy.keep_failed.is_some() {
        use tl_repo::RunHistory;
        let mut repo = tl_repo::GitRepository::open(&repository.local)?;
        let expired = store.collector().expire_failures(policy, dry_run, |run, sha| {
            repo.release(run, sha)?;
            done.expired_failures.set(done.expired_failures.get() + 1);
            let mut runs = done.expired_runs.borrow_mut();
            if runs.len() < tl_store::EXPIRED_LOG {
                runs.push(run.to_string());
            }
            Ok(())
        })?;
        done.expired_failures.set(expired);
    }
    if dry_run {
        return Ok(());
    }
    done.swept_blobs.set(store.sweep_expired_pending_blobs(now)?);
    streaming.sweep_pending_registry(now);
    if let Some(owner) = cleanup {
        done.deleted_bytes.set(tokio::runtime::Handle::current().block_on(store.drain(owner))?);
    }
    Ok(())
}

/// `tl gc --drop`: withdraw every stored output one table or column exposes.
fn withdraw_table<S>(
    store: &Store<S>,
    repository: &Archives,
    branch: &str,
    path: &str,
    dry_run: bool,
    done: &Progress,
) -> Result<()>
where
    Store<S>: ArtifactReader + References + Retirement,
{
    let snapshot = store.history().read_branch(branch)?;
    let head = snapshot.base().head(branch.to_owned());
    let header = super::super::inputs::authorize(snapshot.base())?;
    let catalog = super::super::inputs::source_map(repository, header)?;
    let (table, column) = super::stored(&catalog, path, "drop")?;
    // A composite projection exposes columns of several
    // stored outputs. Each must be wholly exposed here.
    // Dropping it also withdraws that output for any other
    // table sharing it. Editable sources are skipped.
    let fields: Vec<&tl_graph::InputRef> = match column {
        Some(field) => vec![field],
        None => table.columns.values().collect(),
    };
    let mut outputs = tl_core::Map::new();
    for field in fields {
        outputs.entry((field.node.clone(), field.port.clone())).or_insert((field, 0)).1 += 1;
    }
    if outputs.is_empty() {
        outputs.insert((table.row.node.clone(), table.row.port.clone()), (&table.row, 0));
    }
    if outputs.len() > tl_gc::MANUAL_PAGE {
        return Err(invalid("drop spans too many stored outputs"));
    }
    let mut executions = Vec::with_capacity(outputs.len());
    for (output, width) in outputs.into_values() {
        let port = output.port.clone().unwrap_or_default();
        if let Some(execution) = store.drop_execution(&snapshot, output, width)? {
            executions.push((execution, port));
        }
    }
    if executions.is_empty() {
        return Err(invalid("editable sources cannot be evicted"));
    }
    let mut revision = None;
    let mut candidates = Vec::with_capacity(executions.len());
    for (execution, port) in &executions {
        let (stamp, candidate) = store.collector().drop_candidate(execution, port, &head)?;
        if revision.replace(stamp).is_some_and(|r| r != stamp) {
            return Err(Error::PlanStale);
        }
        candidates.push(candidate);
    }
    let sizes: Vec<u64> = candidates.iter().map(|(_, bytes, _)| *bytes).collect();
    let plan = tl_gc::plan_manual_page(head.eviction_epoch, candidates)?;
    let whole = tl_gc::dropped_bytes(&plan, executions.len());
    done.protected.set(whole.is_none());
    done.reclaimable_bytes.set(whole.unwrap_or(0));
    drop(snapshot);
    if dry_run || whole.is_none() {
        return Ok(());
    }
    let mut fence = (head, revision.ok_or(Error::PlanStale)?);
    for ((execution, port), bytes) in executions.into_iter().zip(sizes) {
        done.chosen.borrow_mut().push(("drop", (execution.clone(), port.clone()), bytes));
        // Each withdrawal rechecks protection and must
        // follow the previous one without any other write.
        let epoch = fence.0.eviction_epoch;
        let next = store.collector().withdraw(&execution, &port, epoch, Some((&fence.0, fence.1)))?;
        fence = (store.head(branch)?, next);
    }
    Ok(())
}

/// One log record per real collection, read by the Workbench, then one note
/// per withdrawn output naming it. A daily cleanup that found nothing leaves
/// no record: it would push real ones out of the log.
#[allow(clippy::too_many_arguments)]
fn record<S>(
    store: &Store<S>,
    principal: &str,
    request: &Request,
    policy: &tl_run::GcPolicy,
    now: u64,
    retired_bytes: u64,
    done: &Progress,
    error: Option<String>,
) -> Result<()> {
    let mut withdrawn = done.chosen.take();
    if error.is_some() {
        // Chosen outputs the collection did not reach are still stored.
        let mut kept = Vec::new();
        for item in withdrawn {
            if store.history().is_evicted(&item.1.0, &item.1.1)? {
                kept.push(item);
            }
        }
        withdrawn = kept;
    }
    let idle = withdrawn.is_empty() && done.expired_failures.get() == 0;
    if idle && (error.is_some() || request.scheduled && done.deleted_bytes.get() == 0) {
        return Ok(());
    }
    let mode = serde_json::to_value(&policy.eviction).map_err(tl_core::runtime)?;
    let freed: u64 = withdrawn.iter().map(|(_, _, bytes)| bytes).sum();
    let gc_run = store.collector().record_collection(&tl_store::CollectionRecord {
        at: now,
        principal: principal.to_owned(),
        mode: mode["mode"].as_str().unwrap_or_default().to_owned(),
        target: request.target.clone(),
        selected: withdrawn.len() as u64,
        reclaimable_bytes: freed.saturating_add(done.swept_blobs.get()),
        retired_bytes,
        deleted_bytes: done.deleted_bytes.get(),
        expired_failures: done.expired_failures.get(),
        expired_runs: done.expired_runs.take(),
        scheduled: request.scheduled,
        error,
    })?;
    let mut by_reason = tl_core::Map::<&str, Vec<(String, String)>>::new();
    for (reason, output, _) in withdrawn {
        by_reason.entry(reason).or_default().push(output);
    }
    for (reason, outputs) in by_reason {
        let note = tl_store::EvictionNote {
            at: now,
            reason: reason.into(),
            target: (reason == "drop").then(|| request.target.clone()).flatten(),
            principal: principal.to_owned(),
            gc_run: gc_run.clone(),
        };
        store.history().note_evictions(&outputs, &note)?;
    }
    Ok(())
}
