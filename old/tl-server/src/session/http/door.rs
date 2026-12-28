//! The two places HTTP requests enter: a local owner's own socket, and a
//! server that hosts several projects.
use super::{Door, Exchange, Holder, Parked, Refusal, foreign};
use crate::{
    Ask, Credential, Registry,
    hosted::Hosts,
    local::{Entered, LocalRegistry, Releases, Tenure},
    session::{Port, execute},
};
use hyper::HeaderMap;
use std::sync::Arc;
use tl_api::{Access, Operation, Reply};
use tl_core::{Error, Result, runtime};
use tl_run::{Caller, Once};

/// The lane number `execute` reserves lane 0 against; a request is no lane.
const REQUEST: usize = 1;

/// One local owner, as requests reach it.
pub(crate) struct Local {
    pub registry: LocalRegistry,
    /// The project's folder name.
    pub project: String,
    pub tenure: Arc<Tenure>,
    parked: Parked,
}

type Admitted<T> = std::result::Result<T, Refusal>;

impl Local {
    pub(crate) fn new(registry: LocalRegistry) -> Result<(Arc<Self>, Releases)> {
        let (tenure, releases) = Tenure::new();
        let checkout = registry.project.repository().canonicalize().map_err(runtime)?;
        let project = checkout.file_name().and_then(|name| name.to_str()).unwrap_or_default().into();
        Ok((Arc::new(Local { registry, project, tenure, parked: Default::default() }), releases))
    }

    /// Whom a request comes from. `open` is what it may do without a token.
    pub(crate) fn caller(&self, headers: &HeaderMap, ask: Ask<'_>, open: &Access) -> Result<Caller> {
        let origin = foreign(headers);
        // A token asks for less than the account may do, so a wrong one is
        // never answered as if it were absent.
        if headers.contains_key("authorization") {
            let credential = Credential(self.registry.keys.sent(headers, origin)?);
            return Ok(self.registry.authorize(&credential, self.registry.project.store(), ask)?.1);
        }
        if let Some(origin) = origin {
            return Err(Error::PermissionDenied(format!("pages of {origin} need a token")));
        }
        self.registry.visitor(open, ask)
    }

    fn enter(&self, headers: &HeaderMap, ask: Ask<'_>, open: &Access) -> Admitted<(Entered, Caller)> {
        let entered = Entered::new(&self.tenure).ok_or(Refusal::Stopping)?;
        Ok((entered, self.caller(headers, ask, open)?))
    }

    async fn run(
        &self,
        caller: &Caller,
        exchange: &Exchange,
        operation: Operation,
        once: Option<Once>,
    ) -> Result<()> {
        let (registry, caller) = (&self.registry, Caller { once, ..caller.clone() });
        execute(Port::Http(exchange), REQUEST, &registry.project, caller, operation, &registry.keys, None)
            .await
    }
}

/// An address where a local owner answers: `api.sock`, which only this
/// account can open, or a port of `tl ui`.
pub(crate) struct Window {
    pub local: Arc<Local>,
    /// What the project is called at this address.
    pub project: String,
    pub open: Access,
}

impl Door for Window {
    type Entry = (Entered, Caller);
    const UPLOAD: &'static str = "inline";

    fn admit(&self, project: &str, headers: &HeaderMap, ask: Ask<'_>) -> Admitted<Self::Entry> {
        if project != self.project {
            return Err(Error::NotFound(format!("no project {project:?} at this owner")).into());
        }
        self.local.enter(headers, ask, &self.open)
    }

    fn holder(&self, (_, caller): &Self::Entry) -> Holder {
        Holder { project: self.local.project.clone(), principal: caller.principal.clone() }
    }

    fn parked(&self) -> &Parked {
        &self.local.parked
    }

    async fn run(
        &self,
        (_, caller): &Self::Entry,
        exchange: &Exchange,
        operation: Operation,
        once: Option<Once>,
    ) -> Result<()> {
        self.local.run(caller, exchange, operation, once).await
    }
}

/// The projects of one server, each with its own tokens.
pub(crate) struct Hosted {
    pub hosts: Arc<Hosts>,
    pub parked: Parked,
}

impl Door for Hosted {
    type Entry = (String, Caller);
    const UPLOAD: &'static str = "direct";

    fn admit(&self, project: &str, headers: &HeaderMap, ask: Ask<'_>) -> Admitted<Self::Entry> {
        // An unknown project and a wrong token look the same from outside.
        let denied = || Error::PermissionDenied("this token does not allow that here".into());
        let host = self.hosts.get(project).filter(|host| host.removal.serving()).ok_or_else(denied)?;
        let principal = host.auth.keys.sent(headers, foreign(headers))?;
        let (_, caller) = host.authorize(&Credential(principal), host.project.store(), ask)?;
        Ok((project.to_owned(), caller))
    }

    fn holder(&self, (name, caller): &Self::Entry) -> Holder {
        Holder { project: name.clone(), principal: caller.principal.clone() }
    }

    fn parked(&self) -> &Parked {
        &self.parked
    }

    async fn run(
        &self,
        (name, caller): &Self::Entry,
        exchange: &Exchange,
        operation: Operation,
        once: Option<Once>,
    ) -> Result<()> {
        let host = &self.hosts[name];
        if let Operation::Remove(request) = operation {
            let preview = crate::hosted::removal::answer(name, host, caller, &request).await?;
            return Port::Http(exchange).send(Reply::Removal(Some(Box::new(preview)))).await;
        }
        let caller = Caller { once, ..caller.clone() };
        let hosted = Some((&*host.nodes, &host.auth));
        let keys = &host.auth.keys;
        execute(Port::Http(exchange), REQUEST, &host.project, caller, operation, keys, hosted).await
    }
}
