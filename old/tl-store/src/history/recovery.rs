//! Close interrupted admissions without trusting an obsolete execution plan.
use crate::Store;
use tl_core::{Error, Hash, Result, digest};
use tl_db::{Relation, Transaction};
use tl_history::{Commit, advance_branch};
use tl_owner::{CommitManifest, Fence, Publication, Run, load_run};
use tl_storage::ObjectStore;
impl<S: ObjectStore> Store<S> {
    // Existing catalogs can predate the active keys. Build them in bounded
    // transactions. Repeating any page after a crash is idempotent.
    fn index_active_runs(&self) -> Result<()> {
        if self.owner.read(|tx, _| Ok(tx.lookup(Relation::Authority, "active-index")?.is_some()))? {
            return Ok(());
        }
        let mut after = String::new();
        loop {
            let last = self.owner.write(|tx, _| {
                let keys = tx.page(Relation::Run, "", &after)?;
                for id in &keys {
                    if load_run(tx, id)?.outcome.is_none() {
                        tx.save(Relation::Authority, &format!("active:{id}"), &[])?;
                    }
                }
                if keys.is_empty() {
                    tx.save(Relation::Authority, "active-index", &[])?;
                }
                Ok(keys.into_iter().last())
            })?;
            let Some(key) = last else { return Ok(()) };
            after = key;
        }
    }

    /// Local workers die with the host. Keep their verified progress for
    /// explicit retry and atomically close each old lease under a failed ref.
    /// The active index is updated with admission and terminal publication.
    pub fn recover_local_runs(&self) -> Result<u64> {
        self.index_active_runs()?;
        let mut count = 0;
        loop {
            let keys = self.owner.read(|tx, _| tx.page(Relation::Authority, "active:", ""))?;
            if keys.is_empty() {
                return Ok(count);
            }
            self.owner.write(|tx, fence| {
                for key in &keys {
                    let id = key.strip_prefix("active:").ok_or(Error::PlanStale)?;
                    let mut r = load_run(tx, id)?;
                    if r.head.owner_term >= fence.term() || r.outcome.is_some() || r.git.run_id != id {
                        return Err(Error::PlanStale);
                    }
                    if let Some(stats) = &mut r.stats {
                        stats.sequence += 1;
                        stats.error = Some(Error::Runtime("owner interrupted before publication".into()));
                    }
                    close(tx, fence, r, digest("interrupted-local-run", [id]), false)?;
                }
                Ok(())
            })?;
            count += keys.len() as u64;
        }
    }
}

/// Inherit only the last committed graph. Discard proposed updates and
/// terminalize the admission in the same transaction as its failed ref.
pub(super) fn close(
    tx: &dyn Transaction,
    fence: &Fence,
    mut r: Run,
    fingerprint: Hash,
    head_changed: bool,
) -> Result<Publication> {
    let id = r.git.run_id.as_str();
    let failed = fence.head(tx, &format!("failed/{id}"))?;
    if failed.expected.is_some() {
        return Err(Error::PlanStale);
    }
    let parent = r.head.expected.clone().or_else(|| r.seed.clone());
    let mut next = parent.as_deref().map(|p| Commit::load(tx, p)).transpose()?.unwrap_or_default();
    next.header = CommitManifest {
        overrides: match &r.selection {
            Some(key) if r.git.deps_overridden => {
                tl_owner::load_record::<tl_owner::RunSelection>(tx, key)?.overrides
            }
            _ => Default::default(),
        },
        stats: r.stats.take(),
        git: r.git.clone(),
        status: "failed".into(),
        created_at: tl_owner::unix_now(),
        parent,
        eviction_epoch: fence.epoch(),
        keep_map: next.header.keep_map,
        answers: next.header.answers,
        origin_stores: next.header.origin_stores,
        ..Default::default()
    };
    let commit = next.persist(tx, &r.head.branch, r.head.generation)?;
    advance_branch(tx, &failed, Some(commit.clone()), next.header.created_at)?;
    let outcome = Publication::FailedRef { run: id.into(), commit, head_changed };
    super::retry::remember(tx, &r.head.branch, id)?;
    r.outcome = Some((fingerprint, outcome.clone()));
    tx.put(Relation::Run, id, &r)?;
    tx.remove(Relation::Authority, &format!("active:{id}"))?;
    Ok(outcome)
}
