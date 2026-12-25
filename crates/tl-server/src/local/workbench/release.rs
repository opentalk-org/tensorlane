//! Giving owners back. The Workbench releases an owned store when it has
//! been unused for a while or to make room at the cap, and drops an unused
//! attached grant. The store's session loop alone decides whether its owner
//! steps down (see `Tenure`), so a request racing a release either entered
//! first, and the release is refused, or waits here for the store to be
//! released and then reaches it again; it never uses a half-closed owner.
use super::{Entry, MAX_OPEN, Owners};
use crate::{
    local::{LocalRegistry, attached::Attached, owner::Tenure},
    session::http::Local,
};
use std::{
    convert::Infallible,
    sync::{Arc, Weak},
    time::Duration,
};
use tl_coord::Project;
use tl_core::{Result, invalid};
use tl_run::Caller;
use tl_storage::Provider;
use tokio::sync::MutexGuard;

/// How often unused projects are looked for.
const SWEEP: Duration = Duration::from_secs(10);

#[derive(Default)]
pub(super) enum Slot {
    #[default]
    Closed,
    Owned(Arc<Held>),
    Attached(Arc<Attached>),
}

impl Slot {
    pub(super) fn open(&self) -> bool {
        match self {
            Slot::Closed => false,
            Slot::Owned(held) => !held.tenure.closed(),
            Slot::Attached(attached) => attached.live(),
        }
    }
}

/// A store this process owns. The session loop holds the only strong
/// handle on the project, so it can drop the project before the lock.
pub(super) struct Held {
    local: Weak<Local>,
    tenure: Arc<Tenure>,
}

impl Held {
    pub(super) fn new(local: &Arc<Local>) -> Self {
        Held { local: Arc::downgrade(local), tenure: local.tenure.clone() }
    }

    /// Step down if idle (see `Release::decide`) and wait until the store is
    /// released. Used to remove the store's data (`remove`).
    pub(super) async fn step_down(&self) -> Result<()> {
        self.tenure.release(false).await?;
        self.tenure.ended().await;
        Ok(())
    }

    /// Start one request, unless the owner is stepping down.
    pub(super) fn enter(self: &Arc<Self>) -> Option<Opened> {
        if !self.tenure.enter() {
            return None;
        }
        // Counted before upgrading: the loop keeps its handle until every
        // counted request has left.
        let Some(local) = self.local.upgrade() else {
            self.tenure.leave();
            return None;
        };
        Some(Opened { local: Some(local), held: self.clone() })
    }
}

/// One request on an owned project. While it lives the owner stays.
pub(crate) struct Opened {
    local: Option<Arc<Local>>,
    held: Arc<Held>,
}

impl Opened {
    pub(crate) fn local(&self) -> &Arc<Local> {
        self.local.as_ref().expect("present until dropped")
    }

    fn registry(&self) -> &LocalRegistry {
        &self.local().registry
    }

    pub(crate) fn project(&self) -> &Project<Provider> {
        &self.registry().project
    }

    pub(crate) fn caller(&self) -> Caller {
        let registry = self.registry();
        Caller::unlimited(registry.principal.clone(), registry.project.store().clone())
    }
}

impl Drop for Opened {
    fn drop(&mut self) {
        // Release the project handle before the loop may count it gone.
        self.local.take();
        self.held.tenure.leave();
    }
}

impl Owners {
    /// The project's name at its own owner, which knows only its folder.
    pub(crate) fn folder(&self, index: usize) -> Option<&str> {
        self.entries[index].project.root.file_name()?.to_str()
    }

    /// Where a project's apps run; None for a hosted store.
    pub(crate) fn place(&self, index: usize) -> Option<crate::session::ui::apps::Place<'_>> {
        let super::LocalProject { name, root, store, .. } = &self.entries[index].project;
        Some(crate::session::ui::apps::Place { project: name, root, store: store.as_deref()? })
    }

    /// Enter the project's owner, or lock its slot when this process does
    /// not own it. An owner stepping down is waited for, never used.
    pub(super) async fn settled<'a>(
        &self,
        entry: &'a Entry,
    ) -> std::result::Result<Opened, MutexGuard<'a, Slot>> {
        loop {
            let mut slot = entry.slot.lock().await;
            let Slot::Owned(held) = &*slot else { return Err(slot) };
            if let Some(opened) = held.enter() {
                return Ok(opened);
            }
            let held = held.clone();
            // Its loop needs no slot to finish, so wait without holding one.
            drop(slot);
            held.tenure.ended().await;
            slot = entry.slot.lock().await;
            if matches!(&*slot, Slot::Owned(h) if Arc::ptr_eq(h, &held)) {
                *slot = Slot::Closed;
            }
        }
    }

    /// Owners counted against the cap: those whose store is not released yet.
    fn open_owners(&self) -> usize {
        let mut tenures = self.tenures.lock().unwrap_or_else(|e| e.into_inner());
        tenures.retain(|tenure| !tenure.has_ended());
        tenures.len()
    }

    /// Below the cap, or release the least recently used idle owner. Never
    /// waits on another project's slot: a project being reached is in use.
    pub(super) async fn make_room(&self, except: usize) -> Result<()> {
        if self.open_owners() < MAX_OPEN {
            return Ok(());
        }
        let mut owned: Vec<_> = (self.entries.iter().enumerate())
            .filter(|(index, _)| *index != except)
            .filter_map(|(_, entry)| match &*entry.slot.try_lock().ok()? {
                Slot::Owned(held) if !held.tenure.closed() => Some((entry.used(), entry, held.clone())),
                _ => None,
            })
            .collect();
        owned.sort_by_key(|(used, ..)| *used);
        let mut busy = Vec::new();
        for (_, entry, held) in owned {
            match held.tenure.release(false).await {
                Ok(()) => {
                    held.tenure.ended().await;
                    return Ok(());
                }
                Err(reason) => busy.push(format!("{} is {reason}", entry.project.name)),
            }
        }
        // Another owner may have stepped down meanwhile.
        if self.open_owners() < MAX_OPEN {
            return Ok(());
        }
        Err(invalid(format!(
            "at most {MAX_OPEN} projects stay open in this Workbench and none can be released now: {}; \
             open this project again once one is idle",
            if busy.is_empty() { "every open project is in use".into() } else { busy.join("; ") }
        )))
    }

    /// Give back every project unused for `idle`: release an idle owned
    /// store, and drop an attached grant no request is using, so that its
    /// owner can exit once idle. A busy owner stays and is asked again.
    /// Returns how many owned stores were released.
    pub(crate) async fn release_idle(&self, idle: Duration) -> usize {
        let mut released = 0;
        for entry in &self.entries {
            if entry.used().elapsed() < idle {
                continue;
            }
            let Ok(mut slot) = entry.slot.try_lock() else { continue };
            let held = match &*slot {
                Slot::Owned(held) if held.tenure.has_ended() => {
                    *slot = Slot::Closed;
                    continue;
                }
                Slot::Owned(held) => held.clone(),
                // A forward in flight holds another handle.
                Slot::Attached(attached) if !attached.live() || Arc::strong_count(attached) == 1 => {
                    *slot = Slot::Closed;
                    continue;
                }
                Slot::Attached(_) | Slot::Closed => continue,
            };
            drop(slot);
            if held.tenure.release(false).await.is_ok() {
                held.tenure.ended().await;
                released += 1;
                let mut slot = entry.slot.lock().await;
                if matches!(&*slot, Slot::Owned(h) if Arc::ptr_eq(h, &held)) {
                    *slot = Slot::Closed;
                }
            }
        }
        released
    }

    /// Look for unused projects until the Workbench stops.
    pub(crate) async fn sweep(&self, idle: Duration) -> Infallible {
        loop {
            tokio::time::sleep(SWEEP.min(idle)).await;
            self.release_idle(idle).await;
        }
    }
}
