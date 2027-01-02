//! The project's source, and the programs and pages in it.
use crate::{
    Project,
    error::{Error, Kind, Result},
    project::is_commit,
    wire::{READ, missing, once, split},
};
use bytes::Bytes;
use serde_json::Value;
use tl_api::{EditorRequest, MAX_UPLOAD, Operation, Program, ProgramChange, ProgramState, Revision};
use tl_run::Preview;

/// The most requests that a server takes for one version at once.
const EDITOR_REQUESTS: usize = 512;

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

impl Project {
    /// Give the server a commit that no branch there has, as the Git pack of it, for later plans and runs to name.
    /// Without a pack this only asks. The answer is whether the server still needs the pack.
    pub async fn stage_source(&self, source: Preview, pack: Option<Bytes>) -> Result<bool> {
        #[derive(serde::Deserialize)]
        struct Staged {
            needed: bool,
        }
        let (name, mut body) = split(&Operation::StageSource(source))?;
        if let Some(pack) = pack {
            if body.len() + 1 + pack.len() > MAX_UPLOAD {
                let limit = MAX_UPLOAD >> 20;
                return Err(Error::new(
                    Kind::Schema,
                    format!("a server takes source packs of up to {limit} MiB"),
                ));
            }
            body.push(b'\n');
            body.extend_from_slice(&pack);
        }
        let answer = self.wire.send(&name, body, once()).await?;
        let staged = answer.collect::<Staged>("Source").await?.pop().ok_or_else(|| missing("Source"))?;
        Ok(staged.needed)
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
    /// Any request of `tl lsp`. Each request has one answer, with `result` or `error`.
    pub async fn editor(&self, requests: Vec<EditorRequest>) -> Result<Vec<Value>> {
        let branch = match &self.branch {
            Some(branch) => branch.clone(),
            None => self.db.at().await?,
        };
        let mut answers = Vec::with_capacity(requests.len());
        let mut rest = requests.into_iter();
        while rest.len() > 0 {
            let asked: Vec<_> = rest.by_ref().take(EDITOR_REQUESTS).collect();
            let count = asked.len();
            let ask = Operation::Editor { branch: branch.clone(), at: self.at.clone(), requests: asked };
            let found: Vec<Value> = self.db.wire.read(&ask, "Editor").await?;
            if found.len() != count {
                let said = format!("the server answered {} of {count} editor requests", found.len());
                return Err(Error::new(Kind::Schema, said));
            }
            answers.extend(found);
        }
        Ok(answers)
    }
    async fn ask(&self, method: &str, path: &str) -> Result<Value> {
        self.given(method, path, serde_json::json!({ "path": path })).await
    }
    async fn given(&self, method: &str, path: &str, params: Value) -> Result<Value> {
        let params = serde_json::from_value(params)?;
        let asked = vec![EditorRequest { path: path.into(), method: method.into(), params }];
        let mut answer = self.editor(asked).await?.remove(0);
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
        let method = "textDocument/diagnostic";
        let ask = |path: &String| EditorRequest {
            path: path.clone(),
            method: method.into(),
            params: Default::default(),
        };
        let answers = self.editor(paths.iter().map(ask).collect()).await?;
        let mut found = Vec::new();
        for (path, mut answer) in paths.into_iter().zip(answers) {
            let diagnostics = match answer.get_mut("error").map(Value::take) {
                None | Some(Value::Null) => serde_json::from_value(answer["result"]["items"].take())?,
                Some(error) => vec![serde_json::json!({ "message": error })],
            };
            if !diagnostics.is_empty() {
                found.push((path, diagnostics));
            }
        }
        Ok(found)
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
