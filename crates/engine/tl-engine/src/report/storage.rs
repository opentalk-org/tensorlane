//! What the tables of a store take, version by version, and what keeps each of those.
use serde::Serialize;
use tl_api::Permission;
use tl_core::{Error, Hash, Result};
use tl_run::{Caller, CommitId, Eviction, GcPolicy, RunId};
use tl_tables::Parts;
use tl_types::{AutoDropRecord, GcMode, TargetKey};

use super::collections::Collection;
use super::inventory::Inventory;
use super::other::{StorageCachedOp, StorageIntermediate, StorageOther, Unused};
use super::versions::{Found, Listed, home};
use crate::access;
use crate::engine::LocalEngine;
use crate::plan::{Recorded, key};
use crate::refs::rules;

const TITLE: usize = 160;
/// How often the store is measured if a collection deletes something meanwhile.
const ATTEMPTS: usize = 2;

/// Why collection leaves a version alone: a `branch`, `tag` or `pin` names it, or a `run` works with it or can be
/// retried from it. Without any, it is only in the `history` of a branch, which a policy can end.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Keeper {
    pub kind: &'static str,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StoredVersion {
    pub version: Hash,
    /// The oldest version of the store with these rows, and what its run said about it.
    pub commit: CommitId,
    pub run_id: RunId,
    pub title: String,
    pub made_ms: u64,
    /// When the last version that had these rows was replaced by one without them. `None` while something keeps them.
    pub replaced_ms: Option<u64>,
    pub rows: u64,
    /// What no older version and no table before this one has.
    pub own_bytes: u64,
    /// What goes when the history that has this ends. Zero while something else keeps it.
    pub free_bytes: u64,
    /// What computing the rows took, if its run measured that.
    pub rebuild_s: Option<f64>,
    pub rebuild_usd: Option<f64>,
    pub keepers: Vec<Keeper>,
    /// The selected branch has it now.
    pub current: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StoredTable {
    /// The result with its rows, now or in the newest version.
    pub target: TargetKey,
    /// What versions of the source called it, the current names first.
    pub names: Vec<String>,
    /// Those of its rows, then those that the source adds.
    pub columns: Vec<String>,
    /// The selected branch still has a table of this name.
    pub in_code: bool,
    /// Nothing can compute its rows again.
    pub source: bool,
    /// It belongs to another store, so nothing of it takes room here.
    pub imported: bool,
    /// The selected branch gave up its rows.
    pub evicted: bool,
    /// The selected branch could do so.
    pub droppable: bool,
    /// Its share of the store: what it has together with a table before it in the list counts there.
    pub bytes: u64,
    pub shared_bytes: u64,
    pub free_bytes: u64,
    /// The newest first.
    pub versions: Vec<StoredVersion>,
}

/// Every byte of the store is in a table or in `other_bytes`: commits, indexes, sources, results without a name, as
/// inside of loops, and rows of runs in progress.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StorageBreakdown {
    pub stored_bytes: u64,
    pub other_bytes: u64,
    /// What that is.
    pub other: StorageOther,
    /// The collection that the policy asks for, and what it would delete now.
    pub gc_mode: GcMode,
    pub reclaimable_bytes: u64,
    pub reclaimable_objects: u64,
    /// Failed runs that it would forget.
    pub expired_failures: u64,
    /// Versions that it would give up, and all that only they have. That is in `reclaimable_bytes`.
    pub evicted_commits: u64,
    pub evicted_bytes: u64,
    /// When that was, by the clock of the store.
    pub server_time_ms: u64,
    pub failed_runs: usize,
    /// Those that some version of the source names, the largest first, each with all that it has.
    pub tables: Vec<StoredTable>,
    /// The newest first.
    pub collections: Vec<Collection>,
    /// There are more versions than one answer should have, so older ones may be missing. Their bytes are in
    /// `other_bytes`.
    pub truncated: bool,
}

fn title(message: &str) -> String {
    message.lines().next().unwrap_or_default().chars().take(TITLE).collect()
}

/// A version with what no older version of its table has.
struct Measured {
    found: Found,
    parts: Parts,
}

/// The versions of a table, the oldest first, and what all of them take.
struct Table {
    /// Without its versions, which are here.
    listed: Listed,
    versions: Vec<Measured>,
    total: u64,
}

impl LocalEngine {
    /// The same with what a collection without a policy would delete.
    pub async fn storage_breakdown(&self, caller: &Caller, branch: &str) -> Result<StorageBreakdown> {
        self.storage_breakdown_with_policy(caller, branch, &GcPolicy::default()).await
    }

    /// What the tables of the store take, and what a collection by this policy would delete. The names are those of
    /// `branch`, and before that those of older versions. This is about the whole store, so nobody gets it whose view of
    /// the store has limits.
    pub async fn storage_breakdown_with_policy(
        &self,
        caller: &Caller,
        branch: &str,
        policy: &GcPolicy,
    ) -> Result<StorageBreakdown> {
        let access = access::enter(&self.config().store_id, caller, Permission::Storage)?;
        access.reads_all()?.branch(branch)?;
        for _ in 0..ATTEMPTS {
            if let Some(found) = self.try_breakdown(branch, policy).await? {
                return Ok(found);
            }
        }
        Err(Error::PlanStale)
    }

    /// `None` if something was deleted meanwhile, so that the tables take more than the whole store.
    async fn try_breakdown(&self, branch: &str, policy: &GcPolicy) -> Result<Option<StorageBreakdown>> {
        let head = self.head(branch).await?;
        let protected = rules(&head.state)?.protected;
        let Inventory { tables: found, mut kept, unnamed, records, ops, versions, failed_runs, truncated } =
            self.inventory(head.id.as_ref()).await?;
        let mut measured = Vec::with_capacity(found.len());
        for listed in found {
            measured.push(self.measure(listed).await?);
        }
        // What tables share counts for the first of them, so their order has to be known before.
        measured.sort_by(|a, b| b.total.cmp(&a.total).then_with(|| a.listed.target.cmp(&b.listed.target)));
        let (mut tables, mut taken, mut all) = (Vec::with_capacity(measured.len()), 0, Parts::default());
        for table in measured {
            let mut table = self.stored_table(table, &mut all, &mut kept);
            taken = table.bytes.saturating_add(taken);
            let target = &table.target;
            let stored = head.commit.tables.contains_key(target);
            let lost = |drop: &AutoDropRecord| key(&drop.node, &drop.port) == *target;
            table.evicted = !stored && head.commit.auto_drops.iter().any(lost);
            let computed = head.meta.computed.contains(&target.node);
            let known = computed && head.meta.nodes.contains_key(&target.node);
            // Without its name, nobody can ask for it. A branch of another store is read-only.
            table.droppable = table.in_code && stored && known && !protected && home(&head.commit) == 0;
            tables.push(table);
        }
        // Each part counts once, for the first that has it.
        let unnamed = unnamed.into_iter().map(|((loop_node, node), parts)| {
            let op_hash = ops.get(&node).cloned();
            StorageIntermediate { node, op_hash, loop_node, bytes: all.absorb(&parts) }
        });
        let unnamed: Vec<_> = unnamed.collect();
        let cached = self.stores().tables().add_cache_parts_by_op(&versions, &mut all).await?;
        let cached = cached.into_iter().map(|(op_hash, bytes)| StorageCachedOp { op_hash, bytes }).collect();
        let records = all.absorb(&records);
        let stored = self.stored_objects().await?;
        let Some(other_bytes) = stored.total.checked_sub(taken) else { return Ok(None) };
        let gc_mode = if policy.eviction == Eviction::Manual { GcMode::Manual } else { GcMode::Auto };
        let dry = self.stores().tables().collect(gc_mode, true, policy, Some(&Recorded(self))).await?;
        // The versions that go are in the tables, or in another part of the rest.
        let unused = Unused {
            bytes: dry.deleted_bytes.saturating_sub(dry.evicted_bytes),
            objects: if dry.evicted_commits == 0 { dry.deleted_objects } else { 0 },
        };
        Ok(Some(StorageBreakdown {
            stored_bytes: stored.total,
            other_bytes,
            other: StorageOther::new(other_bytes, unnamed, cached, records, &stored, &unused),
            gc_mode,
            reclaimable_bytes: dry.deleted_bytes,
            reclaimable_objects: dry.deleted_objects,
            expired_failures: dry.expired_failures,
            evicted_commits: dry.evicted_commits,
            evicted_bytes: dry.evicted_bytes,
            server_time_ms: dry.server_time_ms,
            failed_runs,
            tables,
            collections: self.collections().await?,
            truncated,
        }))
    }

    /// Read what each version of a table has, each part once.
    async fn measure(&self, mut listed: Listed) -> Result<Table> {
        let mut own = Parts::default();
        let versions = std::mem::take(&mut listed.versions);
        let mut table = Table { listed, versions: Vec::with_capacity(versions.len()), total: 0 };
        // A part belongs to the oldest version that has it.
        for found in versions {
            let Some(place) = found.made() else { continue };
            let roots: Vec<_> = std::iter::once(&found.root).chain(&found.added).cloned().collect();
            let parts = self.tables_of(&place.commit).add_parts(&roots, &mut own).await?;
            table.total = table.total.saturating_add(parts.bytes());
            table.versions.push(Measured { found, parts });
        }
        Ok(table)
    }

    /// What a table takes besides what the tables before it have, which is in `all`, and what something keeps, which is
    /// in `kept`.
    fn stored_table(&self, table: Table, all: &mut Parts, kept: &mut Parts) -> StoredTable {
        let Table { listed: Listed { target, names, in_code, .. }, versions, total } = table;
        // Another branch can have a newer one than the selected branch.
        let shown = versions.iter().rfind(|version| version.found.current).or(versions.last());
        let shown = shown.map(|version| &version.found);
        let made = shown.and_then(Found::made);
        let mut table = StoredTable {
            names,
            columns: shown.map(|found| found.columns.clone()).unwrap_or_default(),
            in_code,
            source: shown.is_none_or(|found| !found.computed),
            imported: made.is_some_and(|place| home(&place.commit) != 0),
            evicted: false,
            droppable: false,
            bytes: 0,
            shared_bytes: 0,
            free_bytes: 0,
            versions: Vec::with_capacity(versions.len()),
            target,
        };
        for Measured { found, parts } in versions {
            let Some(place) = found.made() else { continue };
            let own_bytes = all.absorb(&parts);
            let free_bytes = if found.keepers.is_empty() { kept.absorb(&parts) } else { 0 };
            table.bytes = table.bytes.saturating_add(own_bytes);
            table.free_bytes = table.free_bytes.saturating_add(free_bytes);
            table.versions.push(StoredVersion {
                version: found.version.clone(),
                commit: place.id.clone(),
                run_id: place.commit.git.run_id.clone(),
                title: title(&place.commit.git.run_message),
                made_ms: place.commit.created_ms,
                replaced_ms: found.replaced_ms,
                rows: found.root.rows,
                own_bytes,
                free_bytes,
                rebuild_s: found.cost.as_ref().map(|cost| cost.sample.worker_s),
                rebuild_usd: found.cost.as_ref().and_then(|cost| self.usd(cost)),
                keepers: found.keepers.into_iter().collect(),
                current: found.current,
            });
        }
        table.versions.reverse();
        table.shared_bytes = total.saturating_sub(table.bytes);
        table
    }
}
