//! What the host of the server supplies for each project: its code, and what only the host can do.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use serde::Serialize;
use tl_api::{Operation, Reply, SchemaApp, Source};
use tl_core::{Error, Map, Result, Set, invalid};
use tl_engine::ProjectStore;
use tl_graph::Compilation;
use tl_run::{Caller, GcPolicy, GitRun, Preview, StoreId};

use crate::engine::ProjectEngine;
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

/// What stands behind the name of a dependency.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DependencyKind {
    /// A commit of a repository that is no project of this server.
    #[default]
    Git,
    /// A commit of a project of this server.
    Pin,
    /// A checkout that `tl.local.toml` puts in place of the commit.
    Dev,
}

/// How a pinned commit compares with the checkout of its project.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Lag {
    Current,
    Behind,
    /// Each has commits that the other lacks.
    Diverged,
    #[default]
    Unknown,
}

/// A dependency as `tl.lock` pins it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Dependency {
    pub alias: String,
    pub git: String,
    pub rev: String,
    /// The locked commit. Empty without one.
    pub sha: String,
    /// The project of this server that it is.
    pub project: Option<String>,
    pub kind: DependencyKind,
    /// It reads the data of the other project, not only its code.
    pub store: bool,
    pub lag: Lag,
    /// Commits of the other project that the pin lacks.
    pub newer: Option<u64>,
    /// Commits under which the history of the other project knows the pinned code.
    pub runs: Vec<String>,
}

/// Code that a run is about to use.
#[async_trait]
pub trait Held: Send + Sync {
    /// Keep it for as long as the run needs it, and say where it is. The run ID and the message stay empty.
    async fn keep(&self) -> Result<GitRun>;
}

/// The text of a file by its path, as the compiler names it.
pub type ReadFile = Arc<dyn Fn(&str) -> Result<String> + Send + Sync>;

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
    /// Whether a branch takes no uncommitted changes, as the project says it.
    pub protects: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Reads a file of it. That blocks.
    pub file: ReadFile,
}

/// The code of a project.
#[async_trait]
pub trait Sources: Send + Sync {
    /// Freeze and compile what a request names. `overrides` replaces dependencies by their alias. The host
    /// refuses a commit that the project does not have.
    async fn freeze(&self, branch: &str, source: &Source, overrides: &Map<String, Preview>)
    -> Result<Frozen>;

    /// Whether the code that the project has committed keeps uncommitted changes off a branch.
    async fn protects(&self, branch: &str) -> Result<bool> {
        Ok((self.freeze(branch, &Source::Current, &Map::new()).await?.protects)(branch))
    }

    /// What the current code depends on. Hosts that know it without compiling say so faster. Of projects that are not
    /// among `visible` they read nothing.
    async fn dependencies(&self, branch: &str, _visible: &Set<String>) -> Result<Vec<Dependency>> {
        Ok(self.freeze(branch, &Source::Current, &Map::new()).await?.dependencies)
    }

    /// The current code with `aliases` replaced by the current code of another project, which `new` names.
    async fn against(
        &self,
        branch: &str,
        aliases: &[String],
        _project: &str,
        new: &Preview,
    ) -> Result<Frozen> {
        let replaced = aliases.iter().map(|alias| (alias.clone(), new.clone())).collect();
        self.freeze(branch, &Source::Current, &replaced).await
    }
}

/// Operations that need more of the host than its engine, such as a checkout, a language server or the
/// processes of apps. Requests are authorized before they get here.
#[async_trait]
pub trait Extension: Send + Sync {
    /// The records of a complete answer, or `None` for an operation that the host does not have either.
    async fn answer(&self, caller: &Caller, operation: Operation) -> Result<Option<Vec<Reply>>>;

    /// Whether the host still needs the Git pack of a source. With a `pack` it keeps that for later requests, which
    /// changes no branch and replaces nothing that is there.
    async fn stage(&self, _source: Preview, _pack: Option<Bytes>) -> Result<bool> {
        Err(invalid("source staging is not available on this server"))
    }
}

/// Objects of a project for workers without storage credentials, and for stores that fetch from it. Keys are checked before they get here.
#[async_trait]
pub trait ObjectProxy: Send + Sync {
    /// A part of an object, or all of it. `None` if there is no such object.
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>>;
    /// Store an object once `body` has ended without an error. A part of one never becomes visible.
    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()>;

    /// The same for an object that still has the version `expected`, or is not there without one. Returns its new
    /// version, or `None` if somebody else was faster.
    async fn swap(
        &self,
        _key: &str,
        _expected: Option<&str>,
        _body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        Err(whole_store())
    }

    /// Store an object that never changes. Returns its version, or `None` if there is one already, which stays.
    async fn create(
        &self,
        _key: &str,
        _size: Option<u64>,
        _body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        Err(whole_store())
    }

    async fn delete(&self, _key: &str) -> Result<()> {
        Err(whole_store())
    }

    /// Up to `limit` objects after `after` in the order of their keys, of those that `shown` admits. Fewer end the
    /// list.
    async fn list(
        &self,
        _prefix: &str,
        _after: Option<&str>,
        _limit: usize,
        _shown: &(dyn for<'k> Fn(&'k str) -> bool + Send + Sync),
    ) -> Result<Vec<ObjectEntry>> {
        Err(whole_store())
    }

    /// The clock that dates the objects.
    async fn time_ms(&self) -> Result<u64> {
        Err(whole_store())
    }
}

fn whole_store() -> Error {
    invalid("this project only gives and takes single objects")
}

/// An object in a list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ObjectEntry {
    pub key: String,
    pub size: u64,
    pub modified_ms: u64,
}

#[async_trait]
impl ObjectProxy for ProjectStore {
    async fn get(&self, key: &str, range: Option<std::ops::Range<u64>>) -> Result<Option<ObjectBody>> {
        let found = self.read_object(key, range).await?;
        Ok(found.map(|found| ObjectBody { size: found.size, version: Some(found.version), data: found.data }))
    }

    async fn put(&self, key: &str, size: Option<u64>, body: BoxStream<'static, Result<Bytes>>) -> Result<()> {
        self.write_object(key, size, body).await
    }

    async fn swap(
        &self,
        key: &str,
        expected: Option<&str>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        self.swap_object(key, expected, body).await
    }

    async fn create(
        &self,
        key: &str,
        size: Option<u64>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        self.create_object(key, size, body).await
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.delete_object(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        shown: &(dyn for<'k> Fn(&'k str) -> bool + Send + Sync),
    ) -> Result<Vec<ObjectEntry>> {
        let found = self.list_objects(prefix, after, limit, shown).await?;
        let found = found.into_iter();
        Ok(found.map(|it| ObjectEntry { key: it.key, size: it.len, modified_ms: it.modified_ms }).collect())
    }

    async fn time_ms(&self) -> Result<u64> {
        self.server_time_ms().await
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
    /// Names what is read, if the store tells versions apart.
    pub version: Option<String>,
    pub data: BoxStream<'static, Result<Bytes>>,
}

/// A project that the server offers.
pub struct Project {
    pub name: String,
    /// Used where a request names no branch.
    pub branch: String,
    pub store: StoreId,
    pub engine: Arc<dyn ProjectEngine>,
    pub sources: Arc<dyn Sources>,
    pub vault: Vault,
    /// What collection keeps, unless a request says otherwise.
    pub retention: Arc<dyn Retention>,
    /// Others than whoever runs this process use the project, so its files and logins are not theirs.
    pub hosted: bool,
    pub extension: Option<Arc<dyn Extension>>,
    pub objects: Option<Arc<dyn ObjectProxy>>,
}
