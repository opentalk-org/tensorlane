//! What the store of a project takes, and its removal.
use serde_json::{Value, json};
use tl_api::{Json, Removal, RemovalPreview};
use tl_cli::LocalProject;
use tl_core::{Error, Map, Result, Set, runtime};
use tl_engine::{Collection, Engine, Keeper, Place, StorageBreakdown, StoredTable, StoredVersion};
use tl_run::{Caller, CommitId, Eviction, GcPolicy, RunId};
use tl_types::GcMode;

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

    fn version(&self, version: &StoredVersion, computed: bool, policy: &GcPolicy) -> Value {
        let seen_at = version.made_ms / 1000;
        let priced = matches!(policy.eviction, Eviction::BreakEven { .. } | Eviction::Budget { .. });
        let unknown = computed && priced && version.rebuild_usd.is_none();
        let ttl = if let Eviction::Ttl { seconds } = policy.eviction { seconds } else { 0 };
        json!({
            "commit": version.commit, "run_id": version.run_id, "title": version.title, "rows": version.rows,
            "own_bytes": version.own_bytes, "free_bytes": version.free_bytes,
            "rebuild_usd": version.rebuild_usd, "seen_at": seen_at, "evicted": false,
            "current": version.current, "reason": unknown.then_some("missing cost estimate"),
            "eligible_at": seen_at.saturating_add(policy.history_s().max(ttl)),
            "keep": version.keepers.iter().map(|keeper| self.keeper(keeper)).collect::<Vec<_>>(),
        })
    }

    /// `parts` are the results without a name that only this table uses.
    fn table(&self, table: &StoredTable, parts: Vec<Value>, policy: &GcPolicy) -> Value {
        let versions = table.versions.iter().map(|version| self.version(version, !table.source, policy));
        json!({
            "key": format!("{}/{}", table.target.node, table.target.port.as_deref().unwrap_or_default()),
            "name": table.names.first(), "columns": table.columns, "in_code": table.in_code,
            "source": table.source, "evicted": table.evicted, "droppable": table.droppable,
            "bytes": table.bytes, "shared_bytes": table.shared_bytes, "free_bytes": table.free_bytes,
            "versions": versions.collect::<Vec<_>>(), "intermediates": parts,
        })
    }
}

/// A collection that is over. The store keeps neither its policy nor who started it.
fn collection(done: &Collection) -> Value {
    json!({
        "target": null, "mode": "unknown", "deleted_bytes": done.deleted_bytes,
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
        let mut usage = json!({
            "policy": policy, "auto": policy.auto, "can_delete": can_delete, "stored": null, "free": null,
            "truncated": false, "tables": [], "other_bytes": null, "other": null, "collections": [],
        });
        // Before its first version a branch has no tables.
        let found = match can_delete {
            true => match engine.storage_breakdown(caller, branch).await {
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
        let StorageBreakdown { stored_bytes, mut other, mut tables, collections, truncated, .. } = found;
        let code = StorageCode::read(self, caller, branch, &other).await;
        let (parts, answer) = code.attribute(&mut tables, &mut other);
        // What a table got from there can make it larger than those before it.
        let mut tables: Vec<_> = tables.into_iter().zip(parts).collect();
        tables.sort_by(|(a, _), (b, _)| {
            let size = |table: &StoredTable| table.bytes.saturating_add(table.shared_bytes);
            size(b).cmp(&size(a)).then_with(|| a.target.cmp(&b.target))
        });
        let (dry, failed, pins) = tokio::try_join!(
            engine.gc_with(caller, GcMode::Manual, true, &policy, None),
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
        let kept = Kept { failed: failed.into_iter().collect(), pins: pins.into_iter().map(path).collect() };
        usage["stored"] = json!(stored_bytes);
        usage["other_bytes"] = json!(other.total());
        usage["other"] = answer;
        usage["free"] =
            json!({ "bytes": dry.deleted_bytes, "failed_runs": dry.expired_failures, "stamp": stamp });
        usage["tables"] =
            tables.into_iter().map(|(table, parts)| kept.table(&table, parts, &policy)).collect();
        usage["collections"] = collections.iter().map(collection).collect();
        usage["truncated"] = json!(truncated);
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
