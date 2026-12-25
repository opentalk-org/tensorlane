//! Removing one listed project's data from the Workbench: the same preview
//! and removal as `tl store rm`. The project's slot stays locked throughout,
//! so no request can open the store again until it is gone.
use super::{Owners, release::Slot};
use crate::{
    Ask,
    local::{attached::Release, remove},
    session::{http::foreign, ui::Reach},
};
use hyper::HeaderMap;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tl_api::{Access, Operation, Permission, Removal, RemovalPreview};
use tl_core::{Error, Result, invalid, runtime};

/// How long a refusal to step down is retried: the owner may still count
/// the Workbench grant this removal just gave back as a connected client.
const SETTLE: Duration = Duration::from_secs(2);

impl Owners {
    /// The launcher's client to ask another process's owner to step down.
    pub(crate) fn with_release(mut self, release: Release) -> Self {
        self.release = Some(release);
        self
    }

    /// What a request may do in this project. A window decides without the
    /// owner, which may be another process or gone.
    fn access(&self, index: usize, headers: &HeaderMap) -> Result<Arc<Access>> {
        let origin = foreign(headers);
        if headers.contains_key("authorization") {
            let store = self.entries[index].project.store.as_ref();
            let store = store.ok_or_else(|| invalid("this project uses a hosted store: ask that server"))?;
            let keys = crate::identity::Keys::local(store);
            let secret = crate::session::ui::bearer(headers).unwrap_or_default();
            return Ok(keys.present(secret, origin)?.1);
        }
        if let Some(origin) = origin {
            return Err(Error::PermissionDenied(format!("pages of {origin} need a token")));
        }
        Ok(self.open.clone())
    }

    pub(crate) fn permits(&self, index: usize, headers: &HeaderMap, operation: &Operation) -> Result<()> {
        self.access(index, headers)?.allows(operation)
    }

    /// The projects where a request has this permission without any list, for
    /// what spans projects and so cannot be limited to a table or branch. A
    /// token belongs to one project and finds no other here.
    pub(crate) fn reaches(&self, headers: &HeaderMap, permission: Permission) -> Reach {
        if !headers.contains_key("authorization") && foreign(headers).is_none() {
            let whole = Ask::Whole(&[permission]).check(&self.open).is_ok();
            return if whole { Reach::All } else { Reach::default() };
        }
        let allowed = |index: &usize| {
            self.access(*index, headers).is_ok_and(|access| Ask::Whole(&[permission]).check(&access).is_ok())
        };
        let names = (0..self.entries.len()).filter(allowed).map(|i| self.entries[i].project.name.clone());
        Reach::Only(names.collect())
    }

    pub(crate) async fn removal(&self, index: usize, request: &Removal) -> Result<Option<RemovalPreview>> {
        match request.confirmed()? {
            None => self.removal_preview(index).await,
            Some((confirm, token)) => self.remove(index, confirm, token, request.force).await.map(Some),
        }
    }

    /// What removing project `index` deletes; None without a local store.
    pub(crate) async fn removal_preview(&self, index: usize) -> Result<Option<RemovalPreview>> {
        let project = &self.entries[index].project;
        let store = project.store.clone().ok_or_else(|| {
            invalid("this project uses a hosted store: remove its data in that server's Workbench")
        })?;
        let (cache, scan, name) = (self.dependencies.clone(), self.scanned(), project.name.clone());
        tokio::task::spawn_blocking(move || {
            let consumers = remove::consumers(&cache.map(&scan), &name);
            remove::preview(&store, &name, consumers)
        })
        .await
        .map_err(runtime)?
    }

    /// Remove project `index` once `confirm` names it and `token` matches
    /// its current preview. An owner this Workbench holds steps down first,
    /// and another process's owner is asked to; either only when idle.
    pub(crate) async fn remove(
        &self,
        index: usize,
        confirm: &str,
        token: &str,
        force: bool,
    ) -> Result<RemovalPreview> {
        let entry = &self.entries[index];
        if confirm != entry.project.name {
            return Err(invalid(format!("type {} to confirm; nothing was removed", entry.project.name)));
        }
        let mut slot = entry.slot.lock().await;
        let preview = self
            .removal_preview(index)
            .await?
            .ok_or_else(|| invalid("this project has no local store yet"))?;
        if preview.token != token {
            return Err(invalid(
                "the store changed since the preview (a run, commit or branch move); preview again",
            ));
        }
        if preview.bucket.is_some() {
            // Its purge waits out the grant quiet period (16 min); a browser
            // request cannot stay open that long.
            return Err(invalid(
                "its payloads live in object storage: run `tl store rm` in the project folder; nothing was removed",
            ));
        }
        preview.check_consumers(force)?;
        preview.check_idle()?;
        let store = entry.project.store.clone().ok_or_else(|| invalid("missing local store"))?;
        // Give back this Workbench's own hold first: a held grant is one of
        // the owner's clients and keeps it from stepping down.
        let held = match std::mem::take(&mut *slot) {
            Slot::Owned(held) => Some(held),
            Slot::Attached(_) | Slot::Closed => None,
        };
        if let Some(held) = held {
            if let Err(error) = held.clone().step_down().await {
                *slot = Slot::Owned(held);
                return Err(error);
            }
        } else if preview.live {
            self.ask_to_step_down(&store, &entry.project.root).await?;
        }
        let expected = preview.clone();
        tokio::task::spawn_blocking(move || remove::remove(&store, &expected)).await.map_err(runtime)??;
        drop(slot);
        Ok(preview)
    }

    /// Ask another `tl` process to give up the store, as `tl store rm` does.
    async fn ask_to_step_down(&self, store: &std::path::Path, root: &std::path::Path) -> Result<()> {
        let release = self.release.ok_or_else(|| {
            invalid("another tl process owns this store; run `tl store rm` in the project folder")
        })?;
        let deadline = Instant::now() + SETTLE;
        loop {
            match release(store.to_owned(), root.to_owned()).await {
                Ok(()) => return Ok(()),
                Err(_) if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(100)).await,
                Err(error) => return Err(error),
            }
        }
    }
}
