//! What the store of a project takes, and its removal.
use serde_json::json;
use tl_api::{Json, Removal, RemovalPreview};
use tl_cli::LocalProject;
use tl_core::{Error, Result, invalid, runtime};
use tl_engine::{Engine, Place};
use tl_run::{Caller, CommitId};
use tl_types::GcMode;

use super::HostOperations;
use crate::serve::owner;
use crate::store::removal;

impl HostOperations {
    /// Only totals: versions share their objects, so none of them has a size of its own. What is unknown is null.
    pub(super) async fn usage(&self, caller: &Caller) -> Result<Json> {
        let store = &self.project.store;
        let (census, policy) = (store.census().await?, store.retention().await?);
        let stored = census.map(|census| census.bytes);
        // What a collection would free is known to those who may start one.
        let free = if caller.scope.granted("storage") && caller.scope.branches.is_none() {
            let dry = Engine::gc(&self.project.engine, caller, GcMode::Manual, true, &policy).await?;
            Some(json!({ "bytes": dry.deleted_bytes, "failed_runs": null }))
        } else {
            None
        };
        let usage = json!({
            "policy": policy, "auto": policy.auto, "can_delete": false, "stored": stored, "free": free,
            "truncated": false, "tables": [], "other_bytes": stored, "collections": [],
        });
        serde_json::from_value(usage).map_err(runtime)
    }

    /// Collection deletes whole versions and never one output of a version that is still there.
    pub(super) async fn evicted(&self, caller: &Caller, commit: &CommitId) -> Result<Json> {
        Engine::log(&self.project.engine, caller, commit, 1).await?;
        serde_json::from_value(json!({ "evicted": [] })).map_err(runtime)
    }

    fn local(&self) -> LocalProject {
        let root = self.project.root.clone();
        // A bucket keeps it under the name of its folder.
        let name = root.file_name().and_then(|name| name.to_str()).unwrap_or("project").to_owned();
        let (Place::Disk(store) | Place::Bucket { pointer: store, .. }) = &self.project.store.place;
        LocalProject { name, root, store: store.clone(), branch: String::new() }
    }

    /// What a removal would delete, or nothing once it is done.
    pub(super) async fn remove(&self, asked: &Removal) -> Result<Option<RemovalPreview>> {
        let confirmed = asked.confirmed()?;
        // The data of a hosted project belongs to whoever configured the server, and a background server only
        // serves the programs of this user. Neither has somebody in front of it who could confirm this.
        if self.hosted || owner::requested().is_some() {
            return Err(Error::PermissionDenied(
                "this server removes no project, use tl store rm where its data is".into(),
            ));
        }
        if confirmed.is_some_and(|(name, _)| name != self.name) {
            return Err(invalid(format!("the name to confirm is {}", self.name)));
        }
        let local = self.local();
        let found = removal::preview(&local).await?;
        let Some((_, token)) = confirmed else {
            return Ok(found.map(|found| RemovalPreview { project: self.name.clone(), ..found }));
        };
        let found = found.ok_or_else(|| Error::NotFound(format!("{} has no data", self.name)))?;
        if found.token != token {
            return Err(Error::PlanStale);
        }
        found.check_consumers(asked.force)?;
        // Refuses as long as a window serves the store, which this process does.
        removal::remove(&local, &found).await?;
        Ok(None)
    }
}
