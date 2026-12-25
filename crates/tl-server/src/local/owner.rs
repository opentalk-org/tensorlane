//! A local owner: its embedded execution node and the single principal it
//! admits. The launcher supplies the node once; every store the process
//! owns gets its own node assembled from it.
use crate::{Ask, Authorized, Credential, Registry, identity::Keys};
use futures::future::BoxFuture;
use rustix::process::geteuid;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tl_api::{Access, GatewayConfig, Permission};
use tl_coord::{Build, Launch, LocalLimits, Project, QueryNode, StartActor, UploadNode};
use tl_core::{Error, Result, invalid};
use tl_run::{Caller, StoreId};
use tl_storage::Provider;
use tokio::sync::{mpsc, oneshot, watch};

pub type NodeParts = (LocalLimits, QueryNode<Provider>, UploadNode);

/// Start the gateways an app asks for, which run until the value is dropped.
/// They act as the caller, and the token and the branch are what they admit.
pub type StartGateways = fn(
    GatewayConfig,
    Arc<Project<Provider>>,
    Caller,
    String,
    String,
) -> BoxFuture<'static, Result<Box<dyn std::any::Any + Send>>>;

#[derive(Clone, Copy)]
pub struct Embedded {
    pub launch: Launch<Provider>,
    pub build: Build,
    pub actor: StartActor<Provider>,
    /// Capacity, query worker and upload path for one store root.
    pub node: fn(&Path) -> Result<NodeParts>,
    pub gateways: StartGateways,
}

impl Embedded {
    pub(super) fn attach(
        &self,
        project: Project<Provider>,
        (capacity, query, upload): NodeParts,
    ) -> Project<Provider> {
        project
            .with_node(self.launch, Some(self.build), capacity)
            .with_actor_node(self.actor)
            .with_upload_node(upload)
            .with_query_node(query)
    }
}

pub(crate) struct LocalRegistry {
    pub(crate) project: Arc<Project<Provider>>,
    pub(super) principal: String,
    /// What this account may do here without a token.
    pub(crate) account: Access,
    pub(crate) keys: Arc<Keys>,
    /// What starts gateways, and the store's directory.
    pub(crate) apps: Option<(StartGateways, PathBuf)>,
}

impl Registry for LocalRegistry {
    type Owner = Project<Provider>;

    fn authorize(
        &self,
        credential: &Credential,
        store: &StoreId,
        ask: Ask<'_>,
    ) -> Result<Authorized<'_, Self::Owner>> {
        if store != self.project.store() {
            return Err(Error::PermissionDenied("unauthorized project operation".into()));
        }
        let caller = if credential.0 == self.principal {
            self.visitor(&self.account, ask)?
        } else {
            self.caller(&credential.0, &self.keys.admit(&credential.0, ask)?)
        };
        Ok((&*self.project, caller))
    }
}

impl LocalRegistry {
    pub(crate) fn caller(&self, principal: &str, access: &Access) -> Caller {
        let (principal, store) = (principal.to_owned(), self.project.store().clone());
        Caller { principal, store, scope: Arc::new(access.scope()), once: None }
    }

    /// A caller without a token, who acts as this account within `access`.
    pub(crate) fn visitor(&self, access: &Access, ask: Ask<'_>) -> Result<Caller> {
        ask.check(access)?;
        Ok(self.caller(&self.principal, access))
    }

    /// `store` is the project's store directory, which keeps its tokens.
    pub(super) fn new(project: Project<Provider>, store: &Path, scratch: bool) -> Self {
        let account = if scratch {
            use Permission::*;
            let mut access = Access::default();
            for permission in [Read, Edit, Run, Code, Call, UseSecret] {
                access.grant(permission, None);
            }
            access
        } else {
            Access::everything()
        };
        LocalRegistry {
            apps: None,
            project: Arc::new(project),
            principal: format!("uid:{}", geteuid().as_raw()),
            account,
            keys: Arc::new(Keys::local(store)),
        }
    }
}

impl LocalRegistry {
    pub(super) fn with_apps(mut self, gateways: StartGateways, store: &Path) -> Self {
        self.apps = Some((gateways, store.to_path_buf()));
        self
    }
}

/// How one local owner gives up its store. Its session loop is the only
/// place that decides, because only it sees its clients, runs and queries;
/// Workbench requests in flight are counted here so that a request either
/// entered before the decision, which then refuses, or never enters.
pub(crate) struct Tenure {
    state: watch::Sender<State>,
    asks: mpsc::UnboundedSender<Release>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct State {
    /// Workbench requests using the project now.
    entered: usize,
    /// Stepping down: no request enters again.
    closed: bool,
    /// The store lock is released and the project dropped.
    ended: bool,
}

/// One request in flight, from admission until it is answered.
pub(crate) struct Entered(Arc<Tenure>);

impl Entered {
    pub(crate) fn new(tenure: &Arc<Tenure>) -> Option<Self> {
        tenure.enter().then(|| Entered(tenure.clone()))
    }
}

impl Drop for Entered {
    fn drop(&mut self) {
        self.0.leave();
    }
}

/// A request to step down, answered with why the owner stays.
pub(crate) struct Release {
    /// A client of another build asks from its own session, which does
    /// not count as another client.
    pub(crate) client: bool,
    pub(crate) reply: oneshot::Sender<Result<()>>,
}

pub(crate) type Releases = mpsc::UnboundedReceiver<Release>;

impl Tenure {
    pub(crate) fn new() -> (Arc<Self>, Releases) {
        let (asks, releases) = mpsc::unbounded_channel();
        (Arc::new(Tenure { state: watch::Sender::new(State::default()), asks }), releases)
    }

    /// Count one Workbench request, unless the owner is stepping down.
    pub(crate) fn enter(&self) -> bool {
        self.state.send_if_modified(|s| {
            if s.closed {
                return false;
            }
            s.entered += 1;
            true
        })
    }

    pub(crate) fn leave(&self) {
        self.state.send_modify(|s| s.entered -= 1);
    }

    pub(super) fn in_use(&self) -> bool {
        self.state.borrow().entered != 0
    }

    /// Changes whenever a request enters or leaves.
    pub(super) fn uses(&self) -> watch::Receiver<State> {
        self.state.subscribe()
    }

    pub(crate) fn closed(&self) -> bool {
        self.state.borrow().closed
    }

    pub(crate) fn has_ended(&self) -> bool {
        self.state.borrow().ended
    }

    /// Admit nothing more, without waiting for what is in flight.
    pub(super) fn refuse(&self) {
        self.state.send_modify(|s| s.closed = true);
    }

    /// Close only while no Workbench request is in flight.
    pub(super) fn close_if_unused(&self) -> bool {
        self.state.send_if_modified(|s| {
            s.closed |= s.entered == 0;
            s.closed
        })
    }

    /// Close now and wait for requests in flight to leave (shutdown).
    pub(super) async fn close(&self) {
        self.refuse();
        let _ = self.state.subscribe().wait_for(|s| s.entered == 0).await;
    }

    pub(super) fn end(&self) {
        self.state.send_modify(|s| {
            s.closed = true;
            s.ended = true;
        });
    }

    /// Resolves once the store lock is released.
    pub(crate) async fn ended(&self) {
        let _ = self.state.subscribe().wait_for(|s| s.ended).await;
    }

    /// Ask the session loop to step down. An owner already stopping has
    /// dropped its loop, so a lost request means it is releasing the store.
    pub(crate) async fn release(&self, client: bool) -> Result<()> {
        let (reply, answer) = oneshot::channel();
        if self.asks.send(Release { client, reply }).is_err() {
            return Ok(());
        }
        answer.await.unwrap_or(Ok(()))
    }
}

impl Release {
    /// Step down only when idle: no runs, no queries, no other clients
    /// (unless a client of another build asks) and no Workbench request.
    pub(super) fn decide(&self, health: &tl_api::Health, clients: usize, tenure: &Tenure) -> Result<()> {
        let count = |n: usize, one: &str, many: &str| format!("{n} {}", if n == 1 { one } else { many });
        let mut busy = Vec::new();
        if health.active_runs != 0 {
            busy.push(count(health.active_runs as usize, "active run", "active runs"));
        }
        if health.active_queries != 0 {
            busy.push(count(health.active_queries as usize, "active query", "active queries"));
        }
        let others = clients.saturating_sub(usize::from(self.client));
        if others != 0 {
            busy.push(count(others, "other connected tl client", "other connected tl clients"));
        }
        let entered = tenure.state.borrow().entered;
        if busy.is_empty() && !tenure.close_if_unused() {
            busy.push(count(entered.max(1), "Workbench request", "Workbench requests"));
        }
        if busy.is_empty() { Ok(()) } else { Err(invalid(format!("busy with {}", busy.join(", ")))) }
    }
}
