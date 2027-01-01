//! Files, diagnostics and row types of a version of the code. They come from Git, so nothing here writes.
mod kept;
#[cfg(test)]
mod tests;

use std::{io, sync::Arc};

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

pub(super) use kept::Kept;
use kept::Version;

use super::HostOperations;
use super::committed::sources;
use crate::project::Project;
use crate::source::{blocking, repository};

/// Requests of one batch, which share a compilation.
const REQUESTS: usize = 512;
/// Versions that are searched for one with code, since an edit of rows has none.
const VERSIONS: usize = 1000;
/// What one batch sends, and source that it compiles.
const BATCH: u64 = tl_lsp::ANSWER_LIMIT;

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
            Self::Checkout => {
                let (source, overrides) = repo.proposal(repo.root(), false, |view| {
                    bounded(view)?;
                    Ok(tl_lang::project_manifest(view, None)?.deps.into_keys().collect())
                })?;
                // Only dependencies that something replaces are looked up in the manifest.
                if overrides.is_empty() {
                    bounded(&repo.at_preview(&source)?)?;
                }
                Ok((source, overrides))
            }
        }
    }

    /// Its files, and what is known of them already.
    fn open(&self, repo: &GitRepository, kept: &Kept) -> Result<(GitVfs, Arc<Version>)> {
        let (source, overrides) = self.freeze(repo)?;
        let view = repo.at_preview(&source)?;
        let direct = pins(&view)?;
        let view = repo.mount_sources(view, &direct, &overrides, None, |_, view| pins(view))?;
        Ok((view, kept.version((source, overrides))))
    }
}

/// The size of a file that is small enough to read.
fn size(view: &dyn Vfs, path: &str) -> Result<u64> {
    let size = view.size(path)?;
    if size > TEXT_LIMIT {
        return Err(invalid(large(path)));
    }
    Ok(size)
}

fn large(path: &str) -> String {
    format!("{path} is larger than 8 MiB")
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
    let (root, kept) = (host.project.root.clone(), host.code.clone());
    blocking(move || {
        let (view, version) = code.open(&repository(&root)?, &kept)?;
        let mut batch = Batch::new(&view, version)?;
        Ok(requests.iter().map(|request| sent(batch.answer(request))).collect())
    })
    .await
}

/// An answer as the API sends it. Deserializing it would copy every level of a large graph once more.
fn sent(answer: Value) -> Json {
    match answer {
        Value::Null => Json::Null,
        Value::Bool(value) => Json::Bool(value),
        Value::Number(value) => match (value.as_i64(), value.as_u64()) {
            (Some(value), _) => Json::Int(value),
            (None, Some(value)) => Json::Large(value),
            (None, None) => value.as_f64().map_or(Json::Null, Json::Float),
        },
        Value::String(text) => Json::Text(text),
        Value::Array(items) => Json::List(items.into_iter().map(sent).collect()),
        Value::Object(fields) => {
            Json::Object(fields.into_iter().map(|(key, value)| (key, sent(value))).collect())
        }
    }
}

/// Compile code within the limits of a batch, and ask about it while its files can be read.
pub(super) async fn compiled<T: Send + 'static>(
    host: &HostOperations,
    code: Code,
    ask: impl FnOnce(&Compilation, &dyn Vfs) -> T + Send + 'static,
) -> Result<T> {
    let (root, kept) = (host.project.root.clone(), host.code.clone());
    blocking(move || {
        let (view, version) = code.open(&repository(&root)?, &kept)?;
        let mut batch = Batch::new(&view, version)?;
        batch.compilable()?;
        let Batch { sources, version, frontend, .. } = &mut batch;
        let files: &dyn Vfs = &**sources;
        let checked = version.compiled(frontend, sources)?;
        match checked.compilation() {
            Some(compilation) => Ok(ask(compilation, files)),
            // The checker says what is wrong as diagnostics, and this as an error.
            None => {
                let _slot = kept::COMPILING.enter();
                Ok(ask(&frontend.compile(files)?, files))
            }
        }
    })
    .await
}

/// Counts the bytes of an answer, which are never needed together.
struct Counter(u64);

impl io::Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

type Validate = fn(&str, &Map<String, Schema>) -> Result<Schema>;

/// The requests of one batch, which share open files, an editor, and a limit. Batches of one version share its
/// compilation.
struct Batch<'a> {
    sources: tl_leaf::Sources<'a>,
    version: Arc<Version>,
    /// Knows the compilation once a request needs it, or somebody else did.
    editor: Option<Editor>,
    frontend: Frontend<Validate>,
    /// Bytes that the answers may still have.
    left: u64,
}

impl<'a> Batch<'a> {
    fn new(view: &'a dyn Vfs, version: Arc<Version>) -> Result<Self> {
        let frontend = Frontend::new(tl_sql::validate_view as Validate);
        let sources = tl_leaf::Sources::new(view)?;
        Ok(Self { sources, version, editor: None, frontend, left: BATCH })
    }

    fn files(&self) -> &dyn Vfs {
        &*self.sources
    }

    /// The same answer, once it is known to fit. The quotes of a text are free, so a batch fits two of the
    /// largest files.
    fn counted(&mut self, answer: Value) -> Result<Value> {
        let quotes = if answer.is_string() { 2 } else { 0 };
        let mut size = Counter(0);
        serde_json::to_writer(&mut size, &answer).map_err(runtime)?;
        let bytes = size.0 - quotes;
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

    /// Why there is too much source to compile, with its manifests and locks, if there is. Each size may take a process
    /// of Git, so a version is measured once.
    fn excess(&self) -> Result<Option<String>> {
        self.version.excess(|| {
            let mut left = BATCH;
            for path in self.sources.paths().filter(|path| tl_lsp::is_compiled(path)) {
                let size = self.files().size(path)?;
                if size > TEXT_LIMIT {
                    return Ok(Some(large(path)));
                }
                let Some(rest) = left.checked_sub(size) else {
                    return Ok(Some("this project has too much source to check it here".into()));
                };
                left = rest;
            }
            Ok(None)
        })
    }

    fn compilable(&self) -> Result<()> {
        self.excess()?.map_or(Ok(()), |why| Err(invalid(why)))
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
        // Everything else about a document is about a pipeline, except what the compiler finds in its other files.
        let read =
            !tl_lsp::plain(method) && !matches!(method, "tensorlane/fileRoles" | "tensorlane/operation");
        let found = method == "textDocument/diagnostic" && tl_lsp::is_compiled(path);
        if read && !path.is_empty() && !path.ends_with(".tlane") && !found {
            return Err(invalid(format!("{method} is about .tlane files, not {path}")));
        }
        if !path.is_empty() {
            let size = size(self.files(), path)?;
            if method == "tensorlane/source" && size > self.left {
                return Err(full());
            }
        }
        if method == "tensorlane/apps" && self.sources.contains("tl.toml") {
            size(self.files(), "tl.toml")?;
        }
        // Types come from every pipeline, though nothing compiles.
        let whole = !tl_lsp::plain(method) && method != "textDocument/formatting";
        // Only the project as a whole says whether a file is data.
        let shows = method == "tensorlane/source" && tl_lsp::may_be_data(path);
        if whole || shows || method == "tensorlane/types" {
            self.compilable()?;
        }
        if self.editor.is_none() {
            let compiled = if tl_lsp::compiles(method) || shows {
                Some(self.version.compiled(&self.frontend, &self.sources)?)
            } else {
                self.version.known()
            };
            self.editor = compiled.map(Editor::from_snapshot);
        }
        if tl_lsp::recovers(method)
            && let Some(snapshot) = self.editor.as_ref().and_then(Editor::snapshot)
        {
            snapshot.recover(&mut self.frontend, &self.sources, || kept::COMPILING.enter())?;
        }
        let mut plain = Editor::default();
        let editor = self.editor.as_mut().unwrap_or(&mut plain);
        let answer = editor.request_in(&mut self.frontend, &self.sources, path, method, &params)?;
        self.counted(answer)
    }
}

fn full() -> Error {
    invalid("one batch has up to 16 MiB of text, ask for less at once")
}
