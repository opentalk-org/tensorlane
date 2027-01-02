//! What `tl` supplies for commands that need more than a client: an engine over the store of this checkout, its
//! secrets, and the long-running services.
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tl_api::{
    ActorPeer, AppAccess, AppRequest, OpenActor, RemovalPreview, Reply, Resources, Secrets, Source, Tokens,
    Visitors,
};
use tl_core::{Result, Set, invalid};
use tl_engine::{LocalEngine, SecretGrants};
use tl_run::{GcPolicy, StoreId};

use crate::{auth::Endpoint, discover::Discovered};

/// A checkout with a store that this machine opens by itself.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalProject {
    /// The name of its folder.
    pub name: String,
    pub root: PathBuf,
    /// The store directory. It need not exist yet.
    pub store: PathBuf,
    /// What a command uses that names no branch.
    pub branch: String,
    /// The `[bucket.<name>]` whose store this uses instead of the directory.
    pub bucket: Option<String>,
}

impl LocalProject {
    pub fn new(root: &Path, store: PathBuf, branch: String) -> Self {
        let name = root.file_name().and_then(|name| name.to_str()).unwrap_or("project").to_owned();
        Self { name, root: root.to_owned(), store, branch, bucket: None }
    }

    /// With the store of a `[bucket.<name>]`.
    pub fn bucket(root: &Path, name: String, branch: String) -> Self {
        Self { bucket: Some(name), ..Self::new(root, root.join(".tensorlane"), branch) }
    }
}

/// An open store. Commands call the engine directly, in this process.
#[derive(Clone)]
pub struct Opened {
    pub engine: Arc<LocalEngine>,
    pub store: StoreId,
    /// What collection keeps, unless a command says otherwise.
    pub retention: GcPolicy,
}

/// What `tl server` starts from.
pub enum ServerSetup {
    Config(PathBuf),
    /// Only the directory with its state, for projects on this machine.
    Root(PathBuf),
}

/// A process that runs until a signal stops it.
pub enum Service {
    /// `tl ui`.
    Workbench {
        /// One project, or those that `--scan` found.
        projects: Vec<Discovered>,
        /// The scanned directory. Names of projects are relative to it.
        scan: Option<PathBuf>,
        listen: SocketAddr,
        /// A page below `views/` to open instead of the graph.
        view: Option<String>,
        visitors: Visitors,
    },
    /// `tl server`.
    Server { setup: ServerSetup, listen: Option<SocketAddr> },
    /// `tl node`: a worker that joins the server of a credential.
    Node { join: Endpoint },
    /// Change the node that runs on this machine.
    Tune { scale: Option<String>, drain: bool },
}

/// The local side of `tl`. Nothing in here serves a project on a remote server.
#[async_trait]
pub trait LocalHost: Send + Sync {
    /// Open the store, and create it if it is not there.
    async fn open(&self, project: &LocalProject) -> Result<Opened>;
    /// Open the store at the address of a directory or a bucket for the project at `root`. Fails if there is none.
    /// Transfers with a server use exactly `login`, if it is given.
    async fn open_existing(&self, root: &Path, address: &str, login: Option<&Endpoint>) -> Result<Opened>;
    /// Values of these secrets, as far as they are set.
    async fn grants(&self, project: &LocalProject, names: Set<String>) -> Result<SecretGrants>;
    /// Change or list secrets. The answer has the names afterwards.
    async fn secrets(&self, project: &LocalProject, request: Secrets) -> Result<Vec<String>>;
    async fn tokens(&self, project: &LocalProject, request: Tokens) -> Result<Reply>;
    async fn set_retention(&self, project: &LocalProject, policy: &GcPolicy) -> Result<()>;
    /// Capacity of this machine, and proof that the payload storage answers.
    async fn resources(&self, project: &LocalProject) -> Result<Resources>;
    /// Where the project answers HTTP for the SDKs. It has to keep answering after this process ended.
    async fn endpoint(&self, project: &LocalProject) -> Result<Endpoint>;
    /// Give an app its token. The future ends when the token stops working.
    async fn attach_app(
        &self,
        project: &LocalProject,
        request: AppRequest,
    ) -> Result<(AppAccess, BoxFuture<'static, ()>)>;
    /// Open an actor for one lifetime, for the process that started this one. The future ends when the actor
    /// does, and dropping it closes the actor.
    async fn open_actor(
        &self,
        _project: &LocalProject,
        request: OpenActor<Source>,
    ) -> Result<(ActorPeer, BoxFuture<'static, Result<()>>)> {
        Err(invalid(format!("this tl cannot hold the actor {} open", request.name)))
    }
    /// What removing the store would delete, or `None` without a store.
    async fn preview_removal(&self, project: &LocalProject) -> Result<Option<RemovalPreview>>;
    /// Delete what the preview shows, or fail if that changed.
    async fn remove(&self, project: &LocalProject, preview: &RemovalPreview) -> Result<()>;
    /// Run a service to its end. `json` asks for its address in one JSON line.
    async fn serve(&self, service: Service, json: bool) -> Result<u8>;
}
