//! What one app holds of its owner: a token, and the gateways beside it, for
//! exactly as long as its launcher holds this lane.
use super::{Lane, http::Local, send};
use crate::identity::keys::identify;
use std::{path::PathBuf, sync::Arc};
use tl_api::{AppAccess, AppRequest, Reply};
use tl_core::{Error, Result, invalid};
use tl_run::StoreId;

/// What the handshake reply tells a client about the owner it reached.
pub(crate) struct Greeting {
    pub store: StoreId,
    pub payload_profile: Option<String>,
    /// The canonical checkout a local owner opened; hosted owners disclose none.
    pub repository: Option<PathBuf>,
    pub build: Option<tl_api::Build>,
    /// The local owner itself, which can also open listeners and step down.
    pub local: Option<Arc<Local>>,
}

/// Forgets the token when the launcher leaves, however it ends.
struct Held<'a> {
    local: &'a Local,
    id: String,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        // The launcher takes the token along to the next owner.
        if !self.local.tenure.closed() {
            let _ = self.local.registry.keys.forget(&self.id);
        }
    }
}

pub(super) async fn serve(lane: &Lane, local: &Local, request: AppRequest) -> Result<()> {
    let registry = &local.registry;
    let (start, store) =
        registry.apps.as_ref().ok_or_else(|| invalid("apps run beside a local store; this one is not"))?;
    let AppRequest { name, access, branch, token, gateways } = request;
    let secret = match token {
        // The app already runs with it, so another one would not reach it.
        Some(secret) if *registry.keys.token(&identify(&secret))? == access => secret,
        Some(_) => {
            return Err(Error::PermissionDenied(format!("the token of app {name} allows something else")));
        }
        None => registry.keys.create(name, access.clone())?.1,
    };
    let held = Held { local, id: identify(&secret) };
    let caller = registry.caller(&held.id, &access);
    let _gateways = start(gateways, registry.project.clone(), caller, secret.clone(), branch).await?;
    let url = format!("unix:{}", store.canonicalize().map_err(tl_core::runtime)?.join("api.sock").display());
    let access = AppAccess { url, project: local.project.clone(), token: secret };
    send(lane, Reply::App(Box::new(access))).await?;
    Err(registry.keys.revoked(&held.id).await)
}
