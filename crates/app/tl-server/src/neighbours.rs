//! Projects of this machine that the server lists without having them open. Requests to one go on to the process
//! that owns its store, so that everybody sees the same runs. What looks at all projects opens a few at a time.
use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{ACCEPT, AUTHORIZATION, CONNECTION, CONTENT_TYPE, HOST, RANGE, TRANSFER_ENCODING};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tl_api::{Access, Permission};
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_run::StoreId;

use crate::auth::{Entry, Refusal};
use crate::http::{Body, drain, encode};
use crate::listen::{check_peer, dial};
use crate::registry::Credential;
use crate::server::Server;
use crate::source::Project;

/// Projects that stay open after a look at them.
const LOOKS: usize = 8;

/// How the host reaches a project that it lists.
#[async_trait]
pub trait Neighbour: Send + Sync {
    /// Open it in this process, for one look.
    async fn look(&self) -> Result<Project>;
    /// The process that owns its store, started if there is none. The token allows no more than `access`.
    async fn owner(&self, access: &Access) -> Result<Owner>;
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
    pub store: StoreId,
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

    pub fn store(&self) -> &StoreId {
        match self {
            Self::Open(project) => &project.store,
            Self::Listed(listed) => &listed.store,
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
        let known = |looks: &VecDeque<Arc<Project>>| {
            looks.iter().find(|project| project.name == listed.name).cloned()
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
        looks.push_back(opened.clone());
        if looks.len() > LOOKS {
            looks.pop_front();
        }
        Ok(opened)
    }
}

impl Server {
    /// The projects that a sender may see with this permission.
    pub(crate) fn seen(&self, credential: &Credential, permission: Permission) -> Vec<Seen> {
        let allowed = credential.access.allow.contains_key(&permission) && credential.objects.is_none();
        let slots = self.projects.values().filter(|slot| allowed && credential.covers(slot.store()));
        let seen = |slot: &Slot| Seen {
            slot: slot.clone(),
            principal: credential.principal.clone(),
            access: credential.access.clone(),
        };
        slots.map(seen).collect()
    }

    pub(crate) async fn look(&self, seen: &Seen) -> Result<Entry> {
        let project = match &seen.slot {
            Slot::Open(project) => project.clone(),
            Slot::Listed(listed) => self.looks.at(listed).await?,
        };
        Ok(Entry { project, principal: seen.principal.clone(), access: seen.access.clone() })
    }
}

/// Send a request on to the owner of `listed`. Its sender is known, and the owner checks what they may do.
pub(crate) async fn forward(
    listed: &Listed,
    access: &Access,
    route: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let opened = async {
        let owner = listed.host.owner(access).await?;
        let socket = dial(&owner.socket).map_err(runtime)?;
        check_peer(&socket)?;
        let opened = hyper::client::conn::http1::handshake(TokioIo::new(socket)).await.map_err(runtime)?;
        Ok::<_, Error>((owner, opened))
    };
    let (owner, (mut sender, connection)) = match opened.await {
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
        if !stores.insert(slot.store().clone()) {
            return Err(invalid(format!("{name} has the store of another project")));
        }
        if named.insert(name.clone(), slot).is_some() {
            return Err(invalid(format!("two projects have the name {name}")));
        }
    }
    Ok(named)
}
