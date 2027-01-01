//! What the store of a project takes, and its removal.
#[cfg(test)]
mod tests;

use serde_json::{Value, json};
use tl_api::{Json, Removal, RemovalPreview};
use tl_cli::LocalProject;
use tl_core::{Error, Map, Result, Set, runtime};
use tl_engine::{Collection, Engine, Keeper, Place, StorageBreakdown, StoredTable, StoredVersion};
use tl_run::{Caller, CommitId, Eviction, GcPolicy, RunId};

use super::HostOperations;
use super::storage_code::StorageCode;
use crate::store::removal;

/// Failed runs that are told from those that still go on.
const FAILED: usize = 10_000;

/// What the engine does not say about the things that keep versions.
struct Kept {
    failed: Set<RunId>,
    /// What each pin protects, by its ID.
    pins: Map<String, String>,
    policy: GcPolicy,
    /// Whether a collection by the policy would give up any version now.
    evicts: bool,
    /// Seconds since the epoch, by the clock of the store.
    now: u64,
}

impl Kept {
    fn keeper(&self, keeper: &Keeper) -> Value {
        let name = &keeper.name;
        let (kind, name) = match keeper.kind {
            "tag" => ("tag", format!("tag/{name}")),
            "run" if self.failed.contains(name) => ("failed", format!("failed/{name}")),
            "run" => ("active", name.clone()),
            kind => (kind, name.clone()),
        };
        json!({ "kind": kind, "name": name, "path": self.pins.get(&keeper.name).filter(|_| kind == "pin") })
    }

    /// When the policy stops to protect a version, in seconds since the epoch.
    fn eligible_at(&self, version: &StoredVersion) -> u64 {
        let ttl = if let Eviction::Ttl { seconds } = self.policy.eviction { seconds } else { 0 };
        let since = version.replaced_ms.unwrap_or(version.made_ms) / 1000;
        since.saturating_add(self.policy.history_s().max(ttl))
    }

    /// Whether the policy evicts by cost.
    fn priced(&self) -> bool {
        matches!(self.policy.eviction, Eviction::BreakEven { .. } | Eviction::Budget { .. })
    }

    /// Whether only its cost could tell if the version goes, and nobody measured that.
    fn unpriced(&self, version: &StoredVersion, computed: bool) -> bool {
        computed && self.priced() && version.rebuild_usd.is_none()
    }

    /// What the policy can free of a version by now.
    fn free_bytes(&self, version: &StoredVersion) -> u64 {
        // Without a price or a cost, a collection leaves it alone.
        let unknown = self.policy.gc_pricing.is_none() || version.rebuild_usd.is_none();
        let stays = !self.evicts || self.priced() && unknown;
        if stays || self.now <= self.eligible_at(version) { 0 } else { version.free_bytes }
    }

    fn version(&self, version: &StoredVersion, computed: bool) -> Value {
        json!({
            "commit": version.commit, "run_id": version.run_id, "title": version.title, "rows": version.rows,
            "own_bytes": version.own_bytes, "free_bytes": self.free_bytes(version),
            "rebuild_usd": version.rebuild_usd, "seen_at": version.made_ms / 1000, "evicted": false,
            "current": version.current,
            "reason": self.unpriced(version, computed).then_some("missing cost estimate"),
            "eligible_at": self.eligible_at(version),
            "keep": version.keepers.iter().map(|keeper| self.keeper(keeper)).collect::<Vec<_>>(),
        })
    }

    /// `parts` are the results without a name that only this table uses.
    fn table(&self, table: &StoredTable, parts: Vec<Value>) -> Value {
        let free = table.versions.iter().map(|version| self.free_bytes(version));
        let versions = table.versions.iter().map(|version| self.version(version, !table.source));
        json!({
            "key": format!("{}/{}", table.target.node, table.target.port.as_deref().unwrap_or_default()),
            "name": table.names.first(), "columns": table.columns, "in_code": table.in_code,
            "source": table.source, "evicted": table.evicted, "droppable": table.droppable,
            "bytes": table.bytes, "shared_bytes": table.shared_bytes,
            "free_bytes": free.fold(0, u64::saturating_add),
            "versions": versions.collect::<Vec<_>>(), "intermediates": parts,
        })
    }
}

/// A collection that is over. The store does not keep who started it.
fn collection(done: &Collection) -> Value {
    json!({
        "target": null, "mode": done.mode, "deleted_bytes": done.deleted_bytes,
        "deleted_objects": done.deleted_objects, "compacted_packs": done.compacted_packs,
        "reclaimable_bytes": done.evicted_bytes, "selected": done.evicted_commits,
        "expired_failures": done.expired_failures, "principal": null, "at": done.at_ms / 1000, "error": null,
    })
}

impl HostOperations {
    /// What each table takes and what keeps it, for callers who may clean up. Others get the total.
    pub(super) async fn usage(&self, caller: &Caller, branch: &str) -> Result<Json> {
        let (store, engine) = (&self.project.store, &self.project.engine);
        let can_delete = caller.scope.granted("storage") && caller.scope.branches.is_none();
        // The stamp comes before all that it stands for, so that a change during the rest makes it look old. No
        // collection then accepts it together with details that it was not taken from.
        let stamp = if can_delete { Some(Engine::gc_stamp(engine, caller).await?) } else { None };
        let policy = store.retention().await?;
        // Nothing here collects by itself, whatever the policy says, so there is no time of the next collection.
        let mut usage = json!({
            "policy": policy, "auto": null, "can_delete": can_delete, "stored": null, "free": null,
            "truncated": false, "tables": [], "other_bytes": null, "other": null, "collections": [],
        });
        // Before its first version a branch has no tables.
        let found = match can_delete {
            true => match engine.storage_breakdown_with_policy(caller, branch, &policy).await {
                Err(Error::NotFound(_)) => None,
                found => Some(found?),
            },
            false => None,
        };
        let Some(found) = found else {
            let stored = store.census().await?.map(|census| census.bytes);
            (usage["stored"], usage["other_bytes"]) = (json!(stored), json!(stored));
            return serde_json::from_value(usage).map_err(runtime);
        };
        let StorageBreakdown { mut other, mut tables, .. } = found;
        let code = StorageCode::read(self, caller, branch, &other).await;
        let (parts, answer) = code.attribute(&mut tables, &mut other);
        // What a table got from there can make it larger than those before it.
        let mut tables: Vec<_> = tables.into_iter().zip(parts).collect();
        tables.sort_by(|(a, _), (b, _)| {
            let size = |table: &StoredTable| (table.bytes, table.shared_bytes);
            size(b).cmp(&size(a)).then_with(|| a.target.cmp(&b.target))
        });
        let (failed, pins) = tokio::try_join!(
            store.failed_runs(FAILED),
            // Whoever may not read everything sees that there is a pin, and not of what.
            async {
                if caller.scope.granted("read") && caller.scope.reads_all() {
                    Engine::pins(engine, caller).await
                } else {
                    Ok(Vec::new())
                }
            }
        )?;
        let path = |(id, pin): (String, tl_engine::PinRef)| (id, pin.label.unwrap_or(pin.commit));
        let kept = Kept {
            failed: failed.into_iter().collect(),
            pins: pins.into_iter().map(path).collect(),
            policy,
            evicts: found.evicted_commits > 0,
            now: found.server_time_ms / 1000,
        };
        usage["stored"] = json!(found.stored_bytes);
        usage["other_bytes"] = json!(other.total());
        usage["other"] = answer;
        usage["free"] = json!({
            "bytes": found.reclaimable_bytes, "objects": found.reclaimable_objects,
            "evicted_commits": found.evicted_commits, "evicted_bytes": found.evicted_bytes,
            "expired_failures": found.expired_failures, "failed_runs": found.expired_failures,
            "mode": found.gc_mode, "stamp": stamp,
        });
        usage["tables"] = tables.into_iter().map(|(table, parts)| kept.table(&table, parts)).collect();
        usage["collections"] = found.collections.iter().map(collection).collect();
        usage["truncated"] = json!(found.truncated);
        serde_json::from_value(usage).map_err(runtime)
    }

    /// Results that a version lacks because somebody gave them up, or a run did not keep them.
    pub(super) async fn evicted(&self, caller: &Caller, commit: &CommitId) -> Result<Json> {
        let found = self.project.engine.evicted_outputs(caller, commit).await?;
        let evicted = found.iter().map(|output| {
            let note = output.at_ms.map(|at_ms| {
                json!({
                    "at": at_ms / 1000, "reason": if output.withdrawn { "drop" } else { &*output.reason },
                    "target": output.names.first(), "principal": null,
                })
            });
            json!({ "node": output.target.node, "port": output.target.port, "note": note })
        });
        let evicted: Vec<_> = evicted.collect();
        serde_json::from_value(json!({ "evicted": evicted, "truncated": false })).map_err(runtime)
    }

    pub(super) fn local(&self) -> LocalProject {
        let root = self.project.root.clone();
        // A bucket keeps it under the name of its folder.
        let name = root.file_name().and_then(|name| name.to_str()).unwrap_or("project").to_owned();
        let (Place::Disk(store) | Place::Bucket { pointer: store, .. }) = &self.project.store.place;
        LocalProject { name, root, store: store.clone(), branch: String::new() }
    }

    /// What a removal would delete, or nothing once it is done.
    pub(super) async fn remove(&self, asked: &Removal) -> Result<Option<RemovalPreview>> {
        // The data of a hosted project belongs to whoever configured the server, and a background server only
        // serves the programs of this user. Neither has somebody in front of it who could confirm this.
        let Some(front) = &self.front else {
            return Err(Error::PermissionDenied(
                "this server removes no project, use tl store rm where its data is".into(),
            ));
        };
        let mut seat = front.seat.lock().await;
        let Some(held) = &*seat else {
            return Err(Error::NotFound(format!("{} has no data", self.name)));
        };
        let preview = removal::answer(&self.local(), &self.name, asked, Some(held), &front.apps).await?;
        if preview.is_none() && asked.confirmed()?.is_some() {
            // The store is gone. Whoever makes a new one gets an owner of its own.
            *seat = None;
            drop(seat);
            self.project.executor.worker.stop().await;
        }
        Ok(preview)
    }
}
