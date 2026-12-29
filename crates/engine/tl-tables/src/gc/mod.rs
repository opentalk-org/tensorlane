//! Collection of unreachable objects of the local store. Ages come from the store's own clock, and nothing
//! younger than the grace period is touched, so a run in progress never loses what it has uploaded.
mod cache;
mod compact;
mod roots;

use tl_core::{Result, invalid, runtime};
use tl_objects::ObjectEntry;
use tl_run::{Eviction, GcPolicy};
use tl_types::{GcMode, GcReport};

pub use self::roots::GitRef;
use self::roots::Marks;
use crate::store::TableStore;
use crate::walk::commit_id;

const PAGE: usize = 1000;
/// Longest time a run may take between storing an object and recording it in a ref that collection reads.
const MAX_UPLOAD_TTL_MS: u64 = 30 * 60 * 1000;
/// Prefixes of immutable objects. Commits go first, so that none outlives its data.
const SWEPT: [&str; 7] = ["commits/", "inbox/", "manifests/", "packs/", "blobs/", GIT_PACKS, "shared/"];
const GIT_PACKS: &str = "git/packs/";
/// Refs whose names are never used again, so that nobody can write one while it is deleted.
const UNIQUE_REFS: [&str; 4] = ["refs/runs/", "refs/failed/", "refs/pins/", "refs/git/"];

/// Whether commits refer to objects with such a key. They never change, and whoever may read all data of a store
/// may read them.
pub fn is_committed(key: &str) -> bool {
    ["commits/", "manifests/", "packs/", "blobs/", GIT_PACKS].iter().any(|kind| key.starts_with(kind))
}

/// Keys of the Git pack with this hash and of its index.
pub fn git_pack_keys(hash: &str) -> [String; 2] {
    ["pack", "idx"].map(|kind| format!("{GIT_PACKS}{hash}.{kind}"))
}

/// One collection.
struct Run<'a> {
    store: &'a TableStore,
    policy: &'a GcPolicy,
    dry_run: bool,
    /// Whether the policy may drop old history.
    evict: bool,
    now: u64,
    grace_ms: u64,
    marks: Marks,
    report: GcReport,
}

impl TableStore {
    pub(crate) async fn collect(&self, mode: GcMode, dry_run: bool, policy: &GcPolicy) -> Result<GcReport> {
        policy.validate()?;
        let now = self.local().server_time_ms().await?;
        let compact = matches!(mode, GcMode::Compact | GcMode::Full);
        // Commits record no compute cost, so the price rules never have evidence to drop a result.
        let evict =
            matches!(mode, GcMode::Auto | GcMode::Full) && matches!(policy.eviction, Eviction::Ttl { .. });
        let mut run = Run {
            store: self,
            policy,
            dry_run,
            evict,
            now,
            grace_ms: policy.grace_s().saturating_mul(1000),
            marks: Marks::new(compact),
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
            },
        };
        run.mark().await?;
        if compact {
            run.compact().await?;
        }
        for prefix in SWEPT {
            run.sweep(prefix).await?;
        }
        run.reap().await?;
        Ok(run.report)
    }
}

impl Run<'_> {
    fn old(&self, time_ms: u64) -> bool {
        self.now.saturating_sub(time_ms) > self.grace_ms
    }

    /// Fail if the marks are too old to delete by. A run that started to use an old object after they were
    /// taken has to show up in the next collection before that object can go, which holds as long as the
    /// grace period is longer than an unrecorded upload and a collection together.
    async fn fence(&self) -> Result<()> {
        let elapsed = self.store.local().server_time_ms().await?.saturating_sub(self.now);
        if elapsed >= self.grace_ms.saturating_sub(MAX_UPLOAD_TTL_MS) {
            let minutes = elapsed / 60_000;
            return Err(runtime(format!(
                "collection stopped after {minutes} minutes, because it would outlast the grace period"
            )));
        }
        Ok(())
    }

    /// Delete the unmarked old objects below a prefix.
    async fn sweep(&mut self, prefix: &str) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let page = self.store.local().list(prefix, after.as_deref(), PAGE).await?;
            let last = page.len() < PAGE;
            after = page.last().map(|entry| entry.key.clone());
            let dead = |entry: &ObjectEntry| self.old(entry.modified_ms) && !self.marks.holds(&entry.key);
            let batch: Vec<_> = page.into_iter().filter(dead).collect();
            if !batch.is_empty() && !self.dry_run {
                self.fence().await?;
                let keys: Vec<_> = batch.iter().map(|entry| entry.key.clone()).collect();
                self.store.local().delete_batch(&keys).await?;
                keys.iter().filter_map(|key| commit_id(key)).for_each(|id| self.store.forget(id));
            }
            self.report.deleted_objects += batch.len() as u64;
            self.report.deleted_bytes += batch.iter().map(|entry| entry.len).sum::<u64>();
            if last {
                return Ok(());
            }
        }
    }

    /// Delete the objects of refs that were deleted long ago. A database keeps no such objects.
    async fn reap(&mut self) -> Result<()> {
        for prefix in UNIQUE_REFS {
            let mut after: Option<String> = None;
            loop {
                let page = self.store.local().list(prefix, after.as_deref(), PAGE).await?;
                let last = page.len() < PAGE;
                after = page.last().map(|entry| entry.key.clone());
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
                if last {
                    break;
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
