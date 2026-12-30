//! Projects of this machine that the server lists without having them open. Requests to one go on to the process
//! that owns its store, so that everybody sees the same runs. What looks at all projects opens a few at a time.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, RANGE, TRANSFER_ENCODING};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tl_api::{About, Access, Operation, Permission, Reply};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_run::{Caller, StoreId};

use crate::auth::{Entry, Refusal};
use crate::http::{Answer, Body, drain, encode, finish, lines};
use crate::lifecycle::{Admitted, Lifecycle};
use crate::listen::{check_peer, dial};
use crate::registry::Credential;
use crate::server::Server;
use crate::source::{Dependency, Project};

/// Projects that stay open after a look at them.
const LOOKS: usize = 8;

/// Whether a listed project has data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Presence {
    Here(StoreId),
    /// No `tl` command has made a store for it yet, or somebody removed that.
    Empty,
    /// Its store is on a server, which has a Workbench of its own.
    Hosted,
}

/// How the host reaches a project that it lists.
#[async_trait]
pub trait Neighbour: Send + Sync {
    /// Where its data is now. It opens nothing and makes no store.
    fn store(&self) -> Result<Presence>;
    /// What its checkout depends on, read without its store. Of projects that are not among `visible` it reads
    /// nothing.
    async fn dependencies(&self, visible: &Set<String>) -> Result<Vec<Dependency>>;
    /// An operation on the project that this window does itself instead of the owner, such as its removal. `None`
    /// for one that the owner does.
    async fn answer(&self, _caller: &Caller, _operation: Operation) -> Result<Option<Vec<Reply>>> {
        Ok(None)
    }
    /// Open it in this process, for one look.
    async fn look(&self) -> Result<Project>;
    /// The process that owns its store, started if there is none. The token allows no more than `access`.
    async fn owner(&self, principal: &str, access: &Access) -> Result<Owner>;
    /// The owner does not know this token of `owner` any more.
    fn rejected(&self, _token: &str) {}
}

/// A server on a socket of this user.
pub struct Owner {
    pub socket: PathBuf,
    pub token: String,
    /// The name that it has for the project.
    pub project: String,
}

pub struct Listed {
    pub name: String,
    pub branch: String,
    pub host: Arc<dyn Neighbour>,
}

/// A project that the server offers.
#[derive(Clone)]
pub(crate) enum Slot {
    Open(Arc<Project>),
    Listed(Arc<Listed>),
}

impl Slot {
    pub fn name(&self) -> &str {
        match self {
            Self::Open(project) => &project.name,
            Self::Listed(listed) => &listed.name,
        }
    }

    pub fn branch(&self) -> &str {
        match self {
            Self::Open(project) => &project.branch,
            Self::Listed(listed) => &listed.branch,
        }
    }

    /// Its store, if it has one that this machine can read.
    pub fn store(&self) -> Option<StoreId> {
        match self {
            Self::Open(project) => Some(project.store.clone()),
            Self::Listed(listed) => match listed.host.store() {
                Ok(Presence::Here(store)) => Some(store),
                _ => None,
            },
        }
    }
}

/// A project that somebody may see, open or not.
pub(crate) struct Seen {
    pub slot: Slot,
    pub principal: String,
    pub access: Arc<Access>,
}

/// The latest looks, so that a search does not open its projects again for every letter.
#[derive(Default)]
pub(crate) struct Looks(Mutex<VecDeque<Arc<Project>>>);

impl Looks {
    async fn at(&self, listed: &Listed) -> Result<Arc<Project>> {
        let missing = |what: &str| Error::NotFound(format!("{} {what}", listed.name));
        let store = match listed.host.store()? {
            Presence::Here(store) => store,
            Presence::Empty => return Err(missing("has no store yet, run a tl command there first")),
            Presence::Hosted => return Err(missing("has its store on a server, open the Workbench of that")),
        };
        // Somebody may have removed its store since the last look, and made another one.
        let known = |looks: &VecDeque<Arc<Project>>| {
            looks.iter().find(|project| project.name == listed.name && project.store == store).cloned()
        };
        if let Some(found) = known(&self.0.lock().unwrap_or_else(PoisonError::into_inner)) {
            return Ok(found);
        }
        let opened = Arc::new(listed.host.look().await?);
        let mut looks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // Another request may have been faster.
        if let Some(found) = known(&looks) {
            return Ok(found);
        }
        looks.retain(|project| project.name != listed.name);
        looks.push_back(opened.clone());
        if looks.len() > LOOKS {
            looks.pop_front();
        }
        Ok(opened)
    }

    fn forget(&self, project: &str) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).retain(|open| open.name != project);
    }
}

/// An open project, whose data stays for as long as somebody looks at it.
pub(crate) struct Look {
    entry: Entry,
    _admitted: Admitted,
}

impl std::ops::Deref for Look {
    type Target = Entry;

    fn deref(&self) -> &Entry {
        &self.entry
    }
}

impl Server {
    pub(crate) fn life(&self, project: &str) -> Result<&Arc<Lifecycle>> {
        self.lives.get(project).ok_or_else(|| Error::NotFound(format!("no project {project}")))
    }

    /// Let a request to a project in, open or not, unless somebody removes its data.
    pub(crate) fn enter(&self, project: &str) -> Result<Admitted> {
        self.life(project)?.admit(project)
    }

    /// The projects that a sender may see with this permission.
    pub(crate) fn seen(&self, credential: &Credential, permission: Permission) -> Vec<Seen> {
        let allowed = credential.access.allow.contains_key(&permission) && credential.objects.is_none();
        let slots = self.projects.values().filter(|slot| allowed && credential.covers(slot.store().as_ref()));
        let seen = |slot: &Slot| Seen {
            slot: slot.clone(),
            principal: credential.principal.clone(),
            access: credential.access.clone(),
        };
        slots.map(seen).collect()
    }

    /// Whether the data of an open project was removed.
    pub(crate) fn removed(&self, project: &str) -> bool {
        self.lives.get(project).is_some_and(|life| life.removed())
    }

    pub(crate) async fn look(&self, seen: &Seen) -> Result<Look> {
        // Opening a store could make a part of it anew.
        let admitted = self.enter(seen.slot.name())?;
        let project = match &seen.slot {
            Slot::Open(project) => project.clone(),
            Slot::Listed(listed) => self.looks.at(listed).await?,
        };
        let entry = Entry { project, principal: seen.principal.clone(), access: seen.access.clone() };
        Ok(Look { entry, _admitted: admitted })
    }
}

/// Do in this process what the owner of `listed` cannot do for it, such as stopping that owner for a removal.
pub(crate) async fn own(
    server: &Server,
    listed: &Listed,
    credential: &Credential,
    operation: Operation,
) -> std::result::Result<Response<Body>, Refusal> {
    let about = Box::new(About::request(&operation));
    let answered = async {
        credential.access.allows(&operation)?;
        let removes = matches!(&operation, Operation::Remove(asked) if asked.confirmed()?.is_some());
        // Until this is over, nobody opens the store or starts its owner again.
        let (_closed, _admitted) = if removes {
            let closed = server.life(&listed.name)?.clone().close(&listed.name).await?;
            server.looks.forget(&listed.name);
            (Some(closed), None)
        } else {
            (None, Some(server.enter(&listed.name)?))
        };
        let store = match listed.host.store()? {
            Presence::Here(store) => store,
            // There is nothing to remove, which is what somebody who asks for that wants to know.
            Presence::Empty if matches!(&operation, Operation::Remove(_)) && !removes => {
                return finish(Answer::one(Reply::Removal(None))?).await;
            }
            Presence::Empty => {
                return Err(Error::NotFound(format!("{} has no store yet", listed.name)));
            }
            Presence::Hosted => {
                return Err(Error::NotFound(format!("the store of {} is on a server", listed.name)));
            }
        };
        let scope = credential.access.scope().into();
        let caller = Caller { principal: credential.principal.clone(), store, scope, once: None };
        let replies = listed.host.answer(&caller, operation).await?;
        let replies = replies.ok_or_else(|| invalid("this operation is not available on this server"))?;
        finish(Answer::complete(lines(&replies)?)).await
    };
    answered.await.map_err(|error| Refusal::Failed(error, about))
}

/// Send a request on to the owner of `listed`. Its sender is known, and the owner checks what they may do.
pub(crate) async fn forward(
    server: &Server,
    listed: &Listed,
    credential: &Credential,
    route: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let opened = async {
        // Held until the owner answers. From then on a removal stops the owner, and with it the rest of the answer.
        let admitted = server.enter(&listed.name)?;
        let owner = listed.host.owner(&credential.principal, &credential.access).await?;
        let socket = dial(&owner.socket).map_err(runtime)?;
        check_peer(&socket)?;
        let opened = hyper::client::conn::http1::handshake(TokioIo::new(socket)).await.map_err(runtime)?;
        Ok::<_, Error>((admitted, owner, opened))
    };
    let (_admitted, owner, (mut sender, connection)) = match opened.await {
        Ok(opened) => opened,
        Err(error) => {
            drain(request.into_body()).await;
            return Err(Refusal::from(error));
        }
    };
    // Ends with the answer, or when either side leaves.
    tokio::spawn(connection);
    let (parts, body) = request.into_parts();
    let path = format!("/v1/{}/{route}", encode(&owner.project));
    let mut onward = Request::builder().method(parts.method).uri(path).header(HOST, "localhost");
    onward = onward.header(AUTHORIZATION, format!("Bearer {}", owner.token));
    for name in [ACCEPT, CONTENT_TYPE, RANGE, "idempotency-key".parse().map_err(runtime)?] {
        if let Some(value) = parts.headers.get(&name) {
            onward = onward.header(name, value);
        }
    }
    let answer = sender.send_request(onward.body(body).map_err(runtime)?).await.map_err(runtime)?;
    // A token that may not do this gets 403, and is still a good one.
    if answer.status() == StatusCode::UNAUTHORIZED {
        listed.host.rejected(&owner.token);
    }
    let (mut parts, body) = answer.into_parts();
    for name in [CONNECTION, TRANSFER_ENCODING] {
        parts.headers.remove(name);
    }
    let body = body.map_frame(move |frame| {
        let _open = &sender;
        frame
    });
    Ok(Response::from_parts(parts, body.map_err(std::io::Error::other).boxed_unsync()))
}

/// All projects by name. No two may share a name, or a store, whose tokens they would then share as well.
pub(crate) fn slots(projects: Vec<Project>, listed: Vec<Listed>) -> Result<Map<String, Slot>> {
    let open = projects.into_iter().map(|project| Slot::Open(Arc::new(project)));
    let (mut named, mut stores) = (Map::new(), Set::new());
    for slot in open.chain(listed.into_iter().map(|listed| Slot::Listed(Arc::new(listed)))) {
        let name = slot.name().to_owned();
        // The list of projects has one of these routes, and clients resolve the others to something else.
        if name.is_empty() || matches!(name.as_str(), "projects" | "." | "..") {
            return Err(invalid(format!("{name:?} cannot name a project")));
        }
        if slot.store().is_some_and(|store| !stores.insert(store)) {
            return Err(invalid(format!("{name} has the store of another project")));
        }
        if named.insert(name.clone(), slot).is_some() {
            return Err(invalid(format!("two projects have the name {name}")));
        }
    }
    Ok(named)
}
