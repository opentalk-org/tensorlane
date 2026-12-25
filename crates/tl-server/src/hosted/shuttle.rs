//! Hand off an authorized export between two concurrent owner sessions.
//! The caller only carries a random receipt. Grants stay on this listener.
use super::{Authority, Caller, Nodes, StoreId};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tl_api::Permission;
use tl_coord::StoreTransfer;
use tl_core::{Error, Map, Result, digest, invalid};

#[derive(Default, Clone)]
pub(super) struct Shuttle(Arc<Mutex<Registry>>);

#[derive(Default)]
struct Registry {
    hosts: Map<StoreId, Weak<Authority>>,
    pending: Map<String, Offer>,
}

struct Offer {
    source: StoreId,
    principal: String,
    target: StoreId,
    expires: Instant,
    transfer: StoreTransfer,
}

pub(crate) struct Ticket {
    token: String,
    queue: Shuttle,
}

fn key(token: &str) -> String {
    digest("hosted-transfer", [token])
}

fn denied() -> Error {
    Error::PermissionDenied("hosted transfer denied or expired".into())
}

impl Ticket {
    pub(crate) fn token(&self) -> &str {
        &self.token
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        // Release the reader lease outside the listener lock.
        let offer = self.queue.0.lock().unwrap().pending.remove(&key(&self.token));
        drop(offer);
    }
}

/// What leaves a project is its data and its code.
const SENDS: [Permission; 2] = [Permission::Read, Permission::Code];
const RECEIVES: [Permission; 1] = [Permission::Branches];

impl Shuttle {
    pub(super) fn register(&self, store: &StoreId, authority: &Arc<Authority>) -> Result<()> {
        let mut registry = self.0.lock().unwrap();
        if registry.hosts.insert(store.clone(), Arc::downgrade(authority)).is_some() {
            return Err(invalid("duplicate hosted store identity"));
        }
        Ok(())
    }

    fn host(&self, store: &StoreId) -> Result<Arc<Authority>> {
        self.0.lock().unwrap().hosts.get(store).and_then(Weak::upgrade).ok_or_else(denied)
    }

    fn owner(&self, auth: &Authority, caller: &Caller, needs: &[Permission]) -> Result<()> {
        if !std::ptr::eq(self.host(&caller.store)?.as_ref(), auth)
            || !auth.transfers(&caller.principal, needs)?
        {
            return Err(denied());
        }
        Ok(())
    }
}

impl Nodes {
    pub(crate) fn offer(
        &self,
        auth: &Authority,
        caller: &Caller,
        target: StoreId,
        transfer: StoreTransfer,
    ) -> Result<Ticket> {
        self.3.owner(auth, caller, &SENDS)?;
        if target == caller.store || self.3.host(&target)?.config.durable() && !auth.config.durable() {
            return Err(denied());
        }
        let ticket = Ticket { token: crate::identity::token()?, queue: self.3.clone() };
        let mut queue = self.3.0.lock().unwrap();
        if queue.pending.len() >= 16 {
            return Err(denied());
        }
        queue.pending.insert(
            key(ticket.token()),
            Offer {
                source: caller.store.clone(),
                principal: caller.principal.clone(),
                target,
                expires: Instant::now() + Duration::from_secs(60),
                transfer,
            },
        );
        Ok(ticket)
    }

    pub(crate) fn claim(
        &self,
        auth: &Authority,
        caller: &Caller,
        remote: &str,
        ticket: &str,
    ) -> Result<StoreTransfer> {
        self.3.owner(auth, caller, &RECEIVES)?;
        let (_, project) = remote.split_once(':').ok_or_else(denied)?;
        let offer = self.3.0.lock().unwrap().pending.remove(&key(ticket)).ok_or_else(denied)?;
        let source = self.3.host(&offer.source)?;
        if !tl_run::remote_name(remote)
            || !source.config.project.contains_key(project)
            || offer.target != caller.store
            || offer.principal == caller.principal
            || !source.transfers(&offer.principal, &SENDS)?
            || offer.expires <= Instant::now()
        {
            return Err(denied());
        }
        Ok(offer.transfer)
    }
}
