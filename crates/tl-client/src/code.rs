//! The project's source, and the programs and pages in it.
use crate::{
    Project,
    error::{Error, Kind, Result},
    project::is_commit,
    wire::{READ, once},
};
use serde_json::Value;
use tl_api::{EditorRequest, Operation, Program, ProgramChange, ProgramState, Revision};

/// The source of a version, without running it.
pub struct Code {
    db: Project,
    branch: Option<String>,
    at: Revision,
}

/// A branch, tag or commit, or a `Revision` such as `Checkout` or the `source` of a plan.
pub enum Version {
    Named(String),
    Exact(Revision),
}
impl From<&str> for Version {
    fn from(name: &str) -> Self {
        if is_commit(name) {
            Version::Exact(Revision::Commit(name.into()))
        } else {
            Version::Named(name.into())
        }
    }
}
impl From<Revision> for Version {
    fn from(revision: Revision) -> Self {
        Version::Exact(revision)
    }
}

impl Code {
    pub(crate) fn new(db: Project) -> Self {
        let (branch, at) = (db.branch.clone(), db.commit.clone().map_or(Revision::Head, Revision::Commit));
        Code { db, branch, at }
    }
    pub fn at(self, version: impl Into<Version>) -> Self {
        match version.into() {
            Version::Named(name) => Code { branch: Some(name), at: Revision::Head, ..self },
            Version::Exact(at) => Code { at, ..self },
        }
    }
    /// Any request of `tl lsp`. Each answer has `result` or `error`.
    pub async fn editor(&self, requests: Vec<EditorRequest>) -> Result<Vec<Value>> {
        let branch = match &self.branch {
            Some(branch) => branch.clone(),
            None => self.db.at().await?,
        };
        self.db.wire.read(&Operation::Editor { branch, at: self.at.clone(), requests }, "Editor").await
    }
    async fn ask(&self, method: &str, path: &str) -> Result<Value> {
        self.given(method, path, serde_json::json!({ "path": path })).await
    }
    async fn given(&self, method: &str, path: &str, params: Value) -> Result<Value> {
        let params = serde_json::from_value(params)?;
        let asked = vec![EditorRequest { path: path.into(), method: method.into(), params }];
        let mut answer = self.editor(asked).await?.pop().unwrap_or_default();
        match answer["error"].as_str() {
            Some(error) => Err(Error::new(Kind::Definition, error)),
            None => Ok(answer["result"].take()),
        }
    }
    pub async fn files(&self) -> Result<Vec<String>> {
        Ok(serde_json::from_value(self.ask("tensorlane/files", "").await?)?)
    }
    pub async fn read(&self, path: &str) -> Result<Value> {
        self.ask("tensorlane/source", path).await
    }
    /// Each pipeline that has any diagnostics, with them.
    pub async fn check(&self) -> Result<Vec<(String, Vec<Value>)>> {
        let paths: Vec<_> = self.files().await?.into_iter().filter(|path| path.ends_with(".tlane")).collect();
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let method = "textDocument/diagnostic";
        let ask = |path: &String| EditorRequest {
            path: path.clone(),
            method: method.into(),
            params: Default::default(),
        };
        let answers = self.editor(paths.iter().map(ask).collect()).await?;
        let found = paths.into_iter().zip(answers).map(|(path, mut answer)| match answer["error"].take() {
            Value::Null => {
                (path, answer["result"]["items"].as_array_mut().map(std::mem::take).unwrap_or_default())
            }
            error => (path, vec![serde_json::json!({ "message": error })]),
        });
        Ok(found.filter(|(_, diagnostics)| !diagnostics.is_empty()).collect())
    }
    pub async fn format(&self, path: &str) -> Result<Value> {
        self.ask("textDocument/formatting", path).await
    }
    /// Source text in python, typescript or rust, with a type for the rows of each `type` in the project.
    pub async fn types(&self, language: &str) -> Result<String> {
        let params = serde_json::json!({ "language": language });
        Ok(serde_json::from_value(self.given("tensorlane/types", "", params).await?)?)
    }
}

/// The apps of a version in tl.toml, and its pages in `views/`.
pub struct Apps(Code);

impl Apps {
    pub(crate) fn new(db: Project) -> Self {
        Apps(Code::new(db))
    }
    /// Which version to list. A program always runs the branch's newest.
    pub fn at(self, version: impl Into<Version>) -> Self {
        Apps(self.0.at(version))
    }
    pub async fn list(&self) -> Result<Vec<Value>> {
        Ok(serde_json::from_value(self.0.ask("tensorlane/apps", "").await?)?)
    }
    pub async fn views(&self) -> Result<Vec<String>> {
        Ok(serde_json::from_value(self.0.ask("tensorlane/views", "").await?)?)
    }
    async fn program(&self, name: &str, change: ProgramChange) -> Result<ProgramState> {
        let how = if change == ProgramChange::Status { READ } else { once() };
        let ask = Operation::Program(Program { branch: self.0.db.at().await?, name: name.into(), change });
        self.0.db.wire.one(&ask, "Program", how).await
    }
    /// The port at the project's address where its page answers.
    pub async fn start(&self, name: &str) -> Result<u16> {
        let state = self.program(name, ProgramChange::Start).await?;
        let why = state.error.unwrap_or_else(|| "the app has no page".into());
        state.port.ok_or_else(|| Error::new(Kind::Execution, [vec![why], state.output].concat().join("\n")))
    }
    pub async fn stop(&self, name: &str) -> Result<()> {
        self.program(name, ProgramChange::Stop).await.map(drop)
    }
    /// Its port, or None while it does not run.
    pub async fn status(&self, name: &str) -> Result<Option<u16>> {
        Ok(self.program(name, ProgramChange::Status).await?.port)
    }
}
