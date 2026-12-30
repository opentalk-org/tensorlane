//! Files, diagnostics and row types of a version of the code. They come from Git, so nothing here writes.
#[cfg(test)]
mod tests;

use serde_json::{Value, json};
use tl_api::{EditorRequest, Json, Revision, Source};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
use tl_engine::{Engine, source_pins};
use tl_graph::{Compilation, Schema};
use tl_lang::Frontend;
use tl_lsp::{Editor, TEXT_LIMIT};
use tl_repo::{Dependency, GitRepository, GitVfs};
use tl_run::{Caller, CommitId, Preview};
use tl_source::Vfs;

use super::HostOperations;
use super::committed::sources;
use crate::project::Project;
use crate::source::{blocking, repository};

/// Requests of one batch, which share a compilation.
const REQUESTS: usize = 512;
/// Versions that are searched for one with code, since an edit of rows has none.
const VERSIONS: usize = 1000;
/// What one batch sends, and source that it compiles.
const BATCH: u64 = 16 << 20;

/// Code that a request names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Code {
    Checkout,
    /// The Git commit of a run.
    Recorded(String),
    Frozen(Preview, Map<String, Preview>),
}

/// Code with the version of the data that it was named by, if there is one.
pub(super) type Found = (Code, Option<CommitId>);

/// The code of a version, or of the last one before it that has any.
async fn recorded(project: &Project, caller: &Caller, reference: &str) -> Result<Option<Found>> {
    let versions = Engine::log(&project.engine, caller, reference, VERSIONS).await?;
    let named = versions.first().map(|version| version.commit.clone());
    let sha = versions.into_iter().map(|version| version.git_sha).find(|sha| !sha.is_empty());
    Ok(sha.map(|sha| (Code::Recorded(sha), named)))
}

pub(super) async fn find(
    host: &HostOperations,
    caller: &Caller,
    branch: &str,
    at: Revision,
) -> Result<Found> {
    caller.scope.branch(branch)?;
    let project = &*host.project;
    match at {
        Revision::Empty => Err(invalid("there is no code before the first version")),
        // Any object of the repository has such a name, whatever branch it belongs to.
        Revision::Proposed(..) if host.fixed().await? => {
            Err(invalid("a hosted project has no local changes, name one of its versions"))
        }
        Revision::Proposed(source, overrides) => Ok((Code::Frozen(source, overrides), None)),
        Revision::Commit(id) => recorded(project, caller, &id)
            .await?
            .ok_or_else(|| Error::NotFound(format!("version {id} has no source of its own"))),
        Revision::Head => match recorded(project, caller, branch).await {
            Ok(Some(found)) => Ok(found),
            Ok(None) => Ok((checkout(host, caller, branch).await?, None)),
            // A name that is wrong must not pass for a project that never ran.
            Err(Error::NotFound(_)) if Engine::branches(&project.engine, caller).await?.is_empty() => {
                Ok((checkout(host, caller, branch).await?, None))
            }
            Err(error) => Err(error),
        },
        Revision::Checkout => Ok((checkout(host, caller, branch).await?, None)),
    }
}

/// The checkout, or the newest code that somebody committed to a hosted project. Both may be of any branch.
async fn checkout(host: &HostOperations, caller: &Caller, branch: &str) -> Result<Code> {
    if caller.scope.branches.is_some() {
        return Err(Error::NotFound(format!("branch {branch} has no code yet that this token may read")));
    }
    if !host.fixed().await? {
        return Ok(Code::Checkout);
    }
    let pushed = sources(&host.project, true).freeze(branch, &Source::Current, &Map::new()).await?;
    Ok(Code::Frozen(pushed.preview, Map::new()))
}

impl Code {
    /// Its files in Git, and what replaces its dependencies.
    pub fn freeze(&self, repo: &GitRepository) -> Result<(Preview, Map<String, Preview>)> {
        match self {
            Self::Recorded(sha) => Ok((repo.run_source("", sha)?, Map::new())),
            Self::Frozen(source, overrides) => Ok((source.clone(), overrides.clone())),
            Self::Checkout => repo.proposal(repo.root(), false, |view| {
                bounded(view)?;
                Ok(tl_lang::project_manifest(view, None)?.deps.into_keys().collect())
            }),
        }
    }

    fn view(&self, repo: &GitRepository) -> Result<GitVfs> {
        let (source, overrides) = self.freeze(repo)?;
        let view = repo.at_preview(&source)?;
        let direct = pins(&view)?;
        repo.mount_sources(view, &direct, &overrides, None, |_, view| pins(view))
    }
}

/// The size of a file that is small enough to read.
fn size(view: &dyn Vfs, path: &str) -> Result<u64> {
    let size = view.size(path)?;
    if size > TEXT_LIMIT {
        return Err(invalid(format!("{path} is larger than 8 MiB")));
    }
    Ok(size)
}

/// Whether the manifest and lock of a project, which name its dependencies, are small enough to read.
fn bounded(view: &dyn Vfs) -> Result<()> {
    let paths = view.paths();
    let mut named = paths.iter().filter(|path| matches!(path.as_str(), "tl.toml" | "tl.lock"));
    named.try_for_each(|path| size(view, path).map(drop))
}

fn pins(view: &dyn Vfs) -> Result<Map<String, Dependency>> {
    bounded(view)?;
    source_pins(view)
}

pub(super) async fn answer(
    host: &HostOperations,
    caller: &Caller,
    branch: &str,
    at: Revision,
    requests: Vec<EditorRequest>,
) -> Result<Vec<Json>> {
    if requests.len() > REQUESTS {
        return Err(invalid(format!("up to {REQUESTS} editor requests at once")));
    }
    answer_from(host, find(host, caller, branch, at).await?.0, requests).await
}

/// The same for code that was found already.
pub(super) async fn answer_from(
    host: &HostOperations,
    code: Code,
    requests: Vec<EditorRequest>,
) -> Result<Vec<Json>> {
    let root = host.project.root.clone();
    blocking(move || {
        let view = code.view(&repository(&root)?)?;
        let mut batch = Batch::new(&view);
        let answers =
            requests.iter().map(|request| serde_json::from_value(batch.answer(request)).map_err(runtime));
        answers.collect()
    })
    .await
}

/// Compile code within the limits of a batch, and ask about it while its files can be read.
pub(super) async fn compiled<T: Send + 'static>(
    host: &HostOperations,
    code: Code,
    ask: impl FnOnce(&Compilation, &dyn Vfs) -> T + Send + 'static,
) -> Result<T> {
    let root = host.project.root.clone();
    blocking(move || {
        let view = code.view(&repository(&root)?)?;
        let mut batch = Batch::new(&view);
        batch.measure()?;
        Ok(ask(&batch.frontend.compile(&view)?, &view))
    })
    .await
}

type Validate = fn(&str, &Map<String, Schema>) -> Result<Schema>;

/// The requests of one batch, which share an editor, its one compilation, and a limit.
struct Batch<'a> {
    view: &'a dyn Vfs,
    editor: Editor,
    frontend: Frontend<Validate>,
    /// Whether there is little enough source to compile, once a request needs to know.
    compilable: Option<Result<()>>,
    /// Bytes that the answers may still have.
    left: u64,
}

impl<'a> Batch<'a> {
    fn new(view: &'a dyn Vfs) -> Self {
        let frontend = Frontend::new(tl_sql::validate_view as Validate);
        Self { view, editor: Editor::default(), frontend, compilable: None, left: BATCH }
    }

    /// The same answer, once it is known to fit. The quotes of a text are free, so a batch fits two of the
    /// largest files.
    fn counted(&mut self, answer: Value) -> Result<Value> {
        let quotes = if answer.is_string() { 2 } else { 0 };
        let bytes = serde_json::to_vec(&answer).map_err(runtime)?.len() as u64 - quotes;
        self.left = self.left.checked_sub(bytes).ok_or_else(full)?;
        Ok(answer)
    }

    /// The result of a request, or why it has none. An error counts too: it may list everything that is wrong.
    fn answer(&mut self, request: &EditorRequest) -> Value {
        match self.one(request) {
            Ok(result) => json!({ "result": result }),
            Err(error) => match self.counted(Value::String(error.to_string())) {
                Ok(why) => json!({ "error": why }),
                Err(full) => json!({ "error": full.to_string() }),
            },
        }
    }

    /// Whether there is little enough source to compile, with its manifests and locks. Each size may take a process of Git.
    fn measure(&self) -> Result<()> {
        let mut left = BATCH;
        for path in self.view.paths().iter().filter(|path| tl_lsp::is_compiled(path)) {
            let rest = left.checked_sub(size(self.view, path)?);
            left = rest.ok_or_else(|| invalid("this project has too much source to check it here"))?;
        }
        Ok(())
    }

    /// The language server answers, within the limits of a batch. Sizes are known before anything is read.
    fn one(&mut self, request: &EditorRequest) -> Result<Value> {
        let method = request.method.as_str();
        if method == "initialize" {
            let mut offered = tl_lsp::capabilities();
            offered.as_object_mut().ok_or_else(|| runtime("no capabilities"))?.remove("renameProvider");
            return self.counted(json!({ "capabilities": offered }));
        }
        // It compiles the project once more, for an edit that nobody can make here.
        if method == "textDocument/rename" {
            return Err(invalid("a version of the code is read-only"));
        }
        let params = serde_json::to_value(&request.params).map_err(runtime)?;
        let path = tl_lsp::subject(method, &request.path, &params);
        // Requests about the whole project name no file.
        for named in [&request.path, path].into_iter().filter(|named| !named.is_empty()) {
            repo_path(named)?;
        }
        // It returns the text, and a file of comments alone is valid whatever it is.
        if method == "textDocument/formatting" && !path.ends_with(".tlane") {
            return Err(invalid("only .tlane files are formatted"));
        }
        if !path.is_empty() {
            let size = size(self.view, path)?;
            if method == "tensorlane/source" && size > self.left {
                return Err(full());
            }
        }
        if method == "tensorlane/apps" && self.view.paths().iter().any(|path| path == "tl.toml") {
            size(self.view, "tl.toml")?;
        }
        // Types come from every pipeline, though nothing compiles.
        let whole = !tl_lsp::plain(method) && method != "textDocument/formatting";
        if whole || method == "tensorlane/types" {
            if self.compilable.is_none() {
                self.compilable = Some(self.measure());
            }
            self.compilable.clone().transpose()?;
        }
        let answer = self.editor.request(&mut self.frontend, self.view, path, method, &params)?;
        self.counted(answer)
    }
}

fn full() -> Error {
    invalid("one batch has up to 16 MiB of text, ask for less at once")
}
