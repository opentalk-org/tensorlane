//! Collection of unreachable objects of the local store. Ages come from the store's own clock, and nothing
//! younger than the grace period is touched, so a run in progress never loses what it has uploaded.
mod cache;
mod compact;
mod lease;
mod pages;
mod prices;
mod recheck;
mod roots;

use tl_core::{Result, invalid, runtime};
use tl_objects::ObjectEntry;
use tl_run::{GcPolicy, RunId};
use tl_types::{Commit, GcMode, GcReport};

use self::lease::Lease;
use self::pages::Pages;
pub use self::prices::RunCost;
pub use self::roots::GitRef;
use self::roots::Marks;
use crate::store::TableStore;
use crate::walk::commit_id;

/// Longest time a run may take between storing an object and recording it in a ref that collection reads.
const MAX_UPLOAD_TTL_MS: u64 = 30 * 60 * 1000;
/// How often a batch may renew a lease that its scan outlasted.
const RENEWALS: usize = 2;
/// Prefixes of immutable objects. Commits go before all others, so that none outlives its data.
const COMMITS: &str = "commits/";
const SWEPT: [&str; 6] = ["inbox/", "manifests/", "packs/", "blobs/", GIT_PACKS, "shared/"];
const GIT_PACKS: &str = "git/packs/";
/// Refs whose names are never used again, so that nobody can write one while it is deleted.
const UNIQUE_REFS: [&str; 4] = ["refs/runs/", "refs/failed/", "refs/pins/", "refs/git/"];

/// Whether commits refer to objects with such a key. They never change, and whoever may read all data of a store
/// may read them.
pub fn is_committed(key: &str) -> bool {
    [COMMITS, "manifests/", "packs/", "blobs/", GIT_PACKS].iter().any(|kind| key.starts_with(kind))
}

/// Keys of the Git pack with this hash and of its index.
pub fn git_pack_keys(hash: &str) -> [String; 2] {
    ["pack", "idx"].map(|kind| format!("{GIT_PACKS}{hash}.{kind}"))
}

/// What whoever made the runs of a store knows about them, and keeps for them outside of it.
#[async_trait::async_trait]
pub trait RunHooks: Send + Sync {
    /// What the run behind a commit recorded about its own cost, or `None` without measurements, as after an edit.
    async fn cost(&self, commit: &Commit) -> Result<Option<RunCost>>;
    /// Give up the source of a run that nothing in the store needs any more. The store forgets the run only after that,
    /// so this can come again for one that is gone already.
    async fn release(&self, _run: &RunId) -> Result<()> {
        Ok(())
    }
}

/// One collection.
struct Run<'a> {
    store: &'a TableStore,
    policy: &'a GcPolicy,
    hooks: Option<&'a dyn RunHooks>,
    dry_run: bool,
    /// Whether the policy may drop old history.
    evict: bool,
    now: u64,
    grace_ms: u64,
    marks: Marks,
    report: GcReport,
}

impl TableStore {
    /// Collect with what is known about the runs. Without that, no price rule drops a result.
    pub async fn collect(
        &self,
        mode: GcMode,
        dry_run: bool,
        policy: &GcPolicy,
        hooks: Option<&dyn RunHooks>,
    ) -> Result<GcReport> {
        policy.validate()?;
        let now = self.local().server_time_ms().await?;
        let compact = matches!(mode, GcMode::Compact | GcMode::Full);
        let evict = matches!(mode, GcMode::Auto | GcMode::Full);
        let priced = evict && policy.gc_pricing.is_some();
        let mut run = Run {
            store: self,
            policy,
            hooks,
            dry_run,
            evict,
            now,
            grace_ms: policy.grace_s().saturating_mul(1000),
            marks: Marks::new(compact || priced),
            report: GcReport {
                mode,
                dry_run,
                epoch: now,
                server_time_ms: now,
                deleted_objects: 0,
                deleted_bytes: 0,
                compacted_packs: 0,
                released_git_runs: Vec::new(),
                reaped_tombstones: 0,
                expired_failures: 0,
                evicted_commits: 0,
                evicted_bytes: 0,
            },
        };
        run.mark().await?;
        if compact {
            run.compact().await?;
        }
        run.sweep_commits().await?;
        // Only now it is certain which runs nothing came from. What fails here waits for the next collection.
        let released = run.release_sources().await?;
        for prefix in SWEPT {
            run.sweep(prefix).await?;
        }
        run.reap().await?;
        released.map(|()| run.report)
    }
}

impl Run<'_> {
    fn old(&self, time_ms: u64) -> bool {
        self.now.saturating_sub(time_ms) > self.grace_ms
    }

    /// Fail if the marks are too old to delete by. A run that started to use an old object after they were
    /// taken has to show up in the next collection before that object can go, which holds as long as the
    /// grace period is longer than an unrecorded upload and a collection together. Returns the time.
    async fn fence(&self) -> Result<u64> {
        let now = self.store.local().server_time_ms().await?;
        let elapsed = now.saturating_sub(self.now);
        if elapsed >= self.grace_ms.saturating_sub(MAX_UPLOAD_TTL_MS) {
            let minutes = elapsed / 60_000;
            return Err(runtime(format!(
                "collection stopped after {minutes} minutes, because it would outlast the grace period"
            )));
        }
        Ok(now)
    }

    fn dead(&self, entry: &ObjectEntry) -> bool {
        self.old(entry.modified_ms) && !self.marks.holds(&entry.key)
    }

    /// Delete the unmarked old commits, but none that a ref started to need after the marks were taken.
    async fn sweep_commits(&mut self) -> Result<()> {
        let mut lease = None;
        let swept = self.sweep_leased(&mut lease).await;
        let ended = match lease {
            Some(lease) => lease.end(self.store).await,
            None => Ok(()),
        };
        swept.and(ended)
    }

    async fn sweep_leased(&mut self, lease: &mut Option<Lease>) -> Result<()> {
        let mut pages = Pages::new(COMMITS);
        while let Some(mut batch) = pages.next(&**self.store.local()).await? {
            batch.retain(|entry| self.dead(entry));
            if !batch.is_empty() && !self.dry_run {
                self.recheck_leased(lease).await?;
                batch.retain(|entry| self.dead(entry));
            }
            self.delete(batch).await?;
        }
        Ok(())
    }

    /// Mark what refs need by now, and return with a lease that lasts until a batch of commits is gone.
    ///
    /// A ref whose writer found no lease was written before this one was taken, so a scan has to begin with the lease that
    /// it ends with. One that took too long counts for nothing. Everybody who wants to keep a commit waits meanwhile, so
    /// this gives up soon where refs are that slow to list.
    async fn recheck_leased(&mut self, lease: &mut Option<Lease>) -> Result<()> {
        for _ in 0..=RENEWALS {
            let now = self.fence().await?;
            let held = Lease::hold(lease.take(), self.store, now).await?;
            let held = lease.insert(held);
            self.recheck().await?;
            held.check(self.store).await?;
            if held.lasts(self.fence().await?) {
                return Ok(());
            }
        }
        Err(runtime(format!(
            "collection stopped, because listing the refs outlasted its lease {} times in a row",
            RENEWALS + 1
        )))
    }

    /// Delete the unmarked old objects below a prefix.
    async fn sweep(&mut self, prefix: &str) -> Result<()> {
        let mut pages = Pages::new(prefix);
        while let Some(mut batch) = pages.next(&**self.store.local()).await? {
            batch.retain(|entry| self.dead(entry));
            if !batch.is_empty() && !self.dry_run {
                self.fence().await?;
            }
            self.delete(batch).await?;
        }
        Ok(())
    }

    async fn delete(&mut self, batch: Vec<ObjectEntry>) -> Result<()> {
        if !batch.is_empty() && !self.dry_run {
            let keys: Vec<_> = batch.iter().map(|entry| entry.key.clone()).collect();
            self.store.local().delete_batch(&keys).await?;
            keys.iter().filter_map(|key| commit_id(key)).for_each(|id| self.store.forget(id));
        }
        self.report.deleted_objects += batch.len() as u64;
        self.report.deleted_bytes += batch.iter().map(|entry| entry.len).sum::<u64>();
        Ok(())
    }

    /// Delete the objects of refs that were deleted long ago. A database keeps no such objects.
    async fn reap(&mut self) -> Result<()> {
        for prefix in UNIQUE_REFS {
            let mut pages = Pages::new(prefix);
            while let Some(page) = pages.next(&**self.store.local()).await? {
                let mut dead = Vec::new();
                for entry in page.into_iter().filter(|entry| self.old(entry.modified_ms)) {
                    let state = self.store.refs.get(&entry.key).await?;
                    if state.body.is_none() && state.token.is_some() {
                        dead.push(entry.key);
                    }
                }
                self.report.reaped_tombstones += dead.len() as u64;
                if !dead.is_empty() && !self.dry_run {
                    self.fence().await?;
                    self.store.local().delete_batch(&dead).await?;
                }
            }
        }
        Ok(())
    }
}

impl Marks {
    /// Whether an object is in use.
    fn holds(&self, key: &str) -> bool {
        let reachable = |reach: &crate::walk::Reach| reach.objects.contains(key);
        if reachable(&self.pinned) || reachable(&self.tips) || self.objects.contains(key) {
            return true;
        }
        if let Some(name) = key.strip_prefix(GIT_PACKS) {
            return name.rsplit_once('.').is_some_and(|(pack, _)| self.git_packs.contains(pack));
        }
        false
    }
}

/// A ref that collection does not know could point at anything, so it has to stop.
fn unknown_ref(key: &str) -> tl_core::Error {
    invalid(format!("collection does not know the ref {key}"))
}
