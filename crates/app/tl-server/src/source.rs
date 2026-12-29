//! What the host of the server supplies for each project: its code, and what only the host can do.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use serde::Serialize;
use tl_api::{Operation, Reply, SchemaApp, Source};
use tl_core::{Map, Result};
use tl_engine::{Engine, ProjectStore};
use tl_graph::Compilation;
use tl_run::{Caller, GcPolicy, GitRun, Preview, StoreId};

use crate::secrets::Vault;

/// A `[run.*]` entry of `tl.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Preset {
    /// Tables as `file.tlane:table`, or whole files.
    pub targets: Vec<String>,
    pub cache: Option<String>,
    pub branch: Option<String>,
}

/// A method of an actor: its parameters with their types and defaults as JSON.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Method {
    pub params: Vec<(String, String, Option<tl_api::Json>)>,
    /// It yields its results one by one.
    #[serde(skip)]
    pub yields: bool,
}

/// A dependency as `tl.lock` pins it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Dependency {
    pub alias: String,
    pub git: String,
    pub rev: String,
    pub sha: String,
    /// The project of this server that it is.
    pub project: Option<String>,
}

/// Code that a run is about to use.
#[async_trait]
pub trait Held: Send + Sync {
    /// Keep it for as long as the run needs it, and say where it is. The run ID and the message stay empty.
    async fn keep(&self) -> Result<GitRun>;
}

/// One version of the code of a project. It leaves nothing behind unless a run keeps it.
#[derive(Clone)]
pub struct Frozen {
    pub compilation: Arc<Compilation>,
    /// Names the code for projects that depend on it.
    pub preview: Preview,
    /// It has changes that no commit of the project has. Whoever made them chose what its presets run.
    pub edited: bool,
    pub held: Arc<dyn Held>,
    pub presets: Map<String, Preset>,
    pub apps: Vec<SchemaApp>,
    /// Methods of each actor by its name in the source.
    pub actors: Map<String, Map<String, Method>>,
    pub dependencies: Vec<Dependency>,
}

/// The code of a project.
#[async_trait]
pub trait Sources: Send + Sync {
    /// Freeze and compile what a request names. `overrides` replaces dependencies by their alias. The host
    /// refuses a commit that the project does not have.
    async fn freeze(&self, branch: &str, source: &Source, overrides: &Map<String, Preview>)
    -> Result<Frozen>;
}

/// Operations that need more of the host than its engine, such as a checkout, a language server or the
/// processes of apps. Requests are authorized before they get here.
#[async_trait]
pub trait Extension: Send + Sync {
    /// The records of a complete answer, or `None` for an operation that the host does not have either.
    async fn answer(&self, caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>>;
}

/// Objects of a project for workers without storage credentials, and for stores that fetch from it. Keys are checked before they get here.
#[async_trait]
pub trait ObjectProxy: Send + Sync {
    /// A part of an object, or all of it. `None` if there is no such object.
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>>;
    /// Store an object once `body` has ended without an error. A part of one never becomes visible.
    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()>;
}

#[async_trait]
impl ObjectProxy for ProjectStore {
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>> {
        let found = self.read_object(key, range).await?;
        Ok(found.map(|found| ObjectBody { size: found.size, data: found.data }))
    }

    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()> {
        self.write_object(key, size, body).await
    }
}

/// What collection keeps. It is stored with the data, so that all replicas agree on it.
#[async_trait]
pub trait Retention: Send + Sync {
    async fn policy(&self) -> Result<GcPolicy>;
    async fn change(&self, policy: &GcPolicy) -> Result<()>;
}

#[async_trait]
impl Retention for ProjectStore {
    async fn policy(&self) -> Result<GcPolicy> {
        self.retention().await
    }

    async fn change(&self, policy: &GcPolicy) -> Result<()> {
        self.set_retention(policy).await
    }
}

/// Lets workers into the cluster of a project: `POST /v1/<project>/join`. Whoever asks may do so, and nobody
/// else can read the answer.
#[async_trait]
pub trait Admission: Send + Sync {
    /// What a worker needs to take part. One that does already names itself, and gets what it needs to stay.
    async fn welcome(&self, project: &str, peer: Option<&str>) -> Result<serde_json::Value>;
}

pub struct ObjectBody {
    /// Size of the whole object.
    pub size: u64,
    pub data: BoxStream<'static, Result<Bytes>>,
}

/// A project that the server offers.
pub struct Project {
    pub name: String,
    /// Used where a request names no branch.
    pub branch: String,
    pub store: StoreId,
    pub engine: Arc<dyn Engine>,
    pub sources: Arc<dyn Sources>,
    pub vault: Vault,
    /// What collection keeps, unless a request says otherwise.
    pub retention: Arc<dyn Retention>,
    /// Others than whoever runs this process use the project, so its files and logins are not theirs.
    pub hosted: bool,
    pub extension: Option<Arc<dyn Extension>>,
    pub objects: Option<Arc<dyn ObjectProxy>>,
}
