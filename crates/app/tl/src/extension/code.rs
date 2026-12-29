//! Files, diagnostics and row types of a version of the code. They come from Git, so nothing here writes.
use serde_json::{Value, json};
use tl_api::{EditorRequest, Json, Revision, Source};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
use tl_engine::{Engine, source_pins};
use tl_lang::{Check, Diagnostic, Frontend, Severity};
use tl_repo::{GitRepository, GitVfs};
use tl_run::{Caller, Preview};
use tl_source::Vfs;

use super::HostOperations;
use super::committed::sources;
use crate::project::Project;
use crate::source::{blocking, repository};

/// Requests of one batch, which share a compilation.
const REQUESTS: usize = 512;
/// Versions that are searched for one with code, since an edit of rows has none.
const VERSIONS: usize = 1000;
/// The largest file that is sent as text.
const TEXT: u64 = 8 << 20;
/// What one batch sends, and source that it compiles.
const BATCH: u64 = 16 << 20;
const SOURCES: [&str; 4] = [".py", ".pyi", ".rs", ".tlane"];

/// Code that a request names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Code {
    Checkout,
    /// The Git commit of a run.
    Recorded(String),
    Frozen(Preview, Map<String, Preview>),
}

/// The code of a version, or of the last one before it that has any.
async fn recorded(project: &Project, caller: &Caller, reference: &str) -> Result<Option<Code>> {
    let versions = Engine::log(&project.engine, caller, reference, VERSIONS).await?.into_iter();
    Ok(versions.map(|version| version.git_sha).find(|sha| !sha.is_empty()).map(Code::Recorded))
}

pub(super) async fn find(host: &HostOperations, caller: &Caller, branch: &str, at: Revision) -> Result<Code> {
    caller.scope.branch(branch)?;
    let project = &*host.project;
    match at {
        Revision::Empty => Err(invalid("there is no code before the first version")),
        // Any object of the repository has such a name, whatever branch it belongs to.
        Revision::Proposed(..) if host.fixed().await? => {
            Err(invalid("a hosted project has no local changes, name one of its versions"))
        }
        Revision::Proposed(source, overrides) => Ok(Code::Frozen(source, overrides)),
        Revision::Commit(id) => recorded(project, caller, &id)
            .await?
            .ok_or_else(|| Error::NotFound(format!("version {id} has no source of its own"))),
        Revision::Head => match recorded(project, caller, branch).await {
            Ok(Some(code)) => Ok(code),
            Ok(None) => checkout(host, branch).await,
            // A name that is wrong must not pass for a project that never ran.
            Err(Error::NotFound(_)) if Engine::branches(&project.engine, caller).await?.is_empty() => {
                checkout(host, branch).await
            }
            Err(error) => Err(error),
        },
        Revision::Checkout => checkout(host, branch).await,
    }
}

/// The checkout, or the newest code that somebody committed to a hosted project.
async fn checkout(host: &HostOperations, branch: &str) -> Result<Code> {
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
                Ok(tl_lang::project_manifest(view, None)?.deps.into_keys().collect())
            }),
        }
    }

    fn view(&self, repo: &GitRepository) -> Result<GitVfs> {
        let (source, overrides) = self.freeze(repo)?;
        let view = repo.at_preview(&source)?;
        let pins = source_pins(&view)?;
        repo.mount_sources(view, &pins, &overrides, None, |_, view| source_pins(view))
    }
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
    let (code, root) = (find(host, caller, branch, at).await?, host.project.root.clone());
    blocking(move || {
        let view = code.view(&repository(&root)?)?;
        let mut batch = Batch::new(&view);
        let answers =
            requests.iter().map(|request| serde_json::from_value(batch.answer(request)).map_err(runtime));
        answers.collect()
    })
    .await
}

fn is_view(path: &str) -> bool {
    let name = path.strip_prefix("views/").and_then(|name| name.strip_suffix(".html"));
    name.is_some_and(|name| !name.is_empty() && !name.contains('/'))
}

fn sorted(view: &dyn Vfs, shown: impl Fn(&str) -> bool) -> Value {
    let mut files = view.paths();
    files.retain(|file| shown(file));
    files.sort();
    json!(files)
}

fn is_source(path: &str) -> bool {
    SOURCES.iter().any(|suffix| path.ends_with(suffix))
}

/// The requests of one batch, which share a compilation and a limit.
struct Batch<'a> {
    view: &'a dyn Vfs,
    checked: Option<Check>,
    /// Bytes that the answers may still have.
    left: u64,
}

impl<'a> Batch<'a> {
    fn new(view: &'a dyn Vfs) -> Self {
        Self { view, checked: None, left: BATCH }
    }

    /// The text of a file, unless that is too much. The size is known before the text is read.
    fn text(&mut self, path: &str) -> Result<String> {
        let size = self.view.size(path)?;
        if size > TEXT {
            return Err(invalid(format!("{path} is larger than 8 MiB")));
        }
        self.spend(size)?;
        self.view.text(path)
    }

    fn spend(&mut self, bytes: u64) -> Result<()> {
        let left = self.left.checked_sub(bytes);
        self.left =
            left.ok_or_else(|| invalid("one batch has up to 16 MiB of text, ask for less at once"))?;
        Ok(())
    }

    /// The same answer, once it is known to fit.
    fn counted(&mut self, answer: Value) -> Result<Value> {
        self.spend(serde_json::to_vec(&answer).map_err(runtime)?.len() as u64)?;
        Ok(answer)
    }

    /// The result of a request, or why it has none. An error counts too: it may list everything that is wrong.
    fn answer(&mut self, request: &EditorRequest) -> Value {
        let found = self.one(request).or_else(|error| {
            let why = error.to_string();
            self.spend(why.len() as u64).map(|()| Err(why)).unwrap_or_else(|full| Err(full.to_string()))
        });
        match found {
            Ok(result) => json!({ "result": result }),
            Err(error) => json!({ "error": error }),
        }
    }

    /// What the compiler says about all files, once for the whole batch.
    fn check(&mut self) -> Result<&Check> {
        let check = match self.checked.take() {
            Some(check) => check,
            None => {
                let mut left = BATCH;
                for path in self.view.paths().iter().filter(|path| is_source(path)) {
                    let rest = left.checked_sub(self.view.size(path)?);
                    left =
                        rest.ok_or_else(|| invalid("this project has too much source to check it here"))?;
                }
                Frontend::new(tl_sql::validate_view).check(self.view)?
            }
        };
        Ok(self.checked.insert(check))
    }

    /// The method names of the language server, whose answers these are.
    fn one(&mut self, request: &EditorRequest) -> Result<Value> {
        let view = self.view;
        let params = serde_json::to_value(&request.params).map_err(runtime)?;
        match request.method.as_str() {
            "tensorlane/files" => self.counted(sorted(view, is_source)),
            "tensorlane/views" => self.counted(sorted(view, is_view)),
            "tensorlane/source" => {
                let path = repo_path(params["path"].as_str().unwrap_or(&request.path))?;
                let text =
                    is_source(path) || is_view(path) || path.ends_with(".toml") || path.ends_with(".lock");
                if !text {
                    return Err(invalid("expected a source, view, manifest or lock file"));
                }
                self.text(path).map(Value::String)
            }
            "tensorlane/types" => {
                let types = tl_lang::row_types(view, params["language"].as_str().unwrap_or_default())?;
                self.spend(types.len() as u64)?;
                Ok(Value::String(types))
            }
            "tensorlane/apps" => {
                let apps = tl_lang::project_manifest(view, None)?.app.into_iter();
                let app = |(name, app)| {
                    let mut app = serde_json::to_value(app).map_err(runtime)?;
                    app["name"] = Value::String(name);
                    Ok(app)
                };
                self.counted(apps.map(app).collect::<Result<_>>()?)
            }
            "textDocument/diagnostic" => {
                let path = repo_path(&request.path)?;
                let text = self.text(path)?;
                let own = self.check()?.diagnostics.iter().filter(|found| found.file == path);
                let items: Vec<_> = own.map(|found| item(&text, found)).collect();
                self.counted(json!({ "kind": "full", "items": items }))
            }
            "textDocument/formatting" => {
                let path = repo_path(&request.path)?;
                if !path.ends_with(".tlane") {
                    return Err(invalid("only .tlane files have a format"));
                }
                let text = self.text(path)?;
                let formatted = tl_cli::format_source(&text).map_err(|error| error.context(path))?;
                self.spend(formatted.len() as u64)?;
                let whole = json!({ "start": position(&text, 0), "end": position(&text, text.len()) });
                Ok(json!([{ "range": whole, "newText": formatted }]))
            }
            method => Err(invalid(format!("unsupported editor request {method}"))),
        }
    }
}

/// A place in a text as editors count it, in UTF-16.
fn position(text: &str, byte: usize) -> Value {
    let before = &text[..byte];
    let start = before.rfind('\n').map_or(0, |end| end + 1);
    json!({ "line": before.matches('\n').count(), "character": before[start..].encode_utf16().count() })
}

fn item(text: &str, found: &Diagnostic) -> Value {
    let start = text.floor_char_boundary(found.offset.min(text.len()));
    let rest = &text[start..];
    let name = rest.bytes().take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_').count();
    let end = start + name.max(rest.chars().next().map_or(0, char::len_utf8));
    // An editor shows the place beside the message.
    let message = found.message.strip_prefix(&format!("{}:", found.file)).unwrap_or(&found.message);
    let message = message.trim_start();
    let message = message.strip_prefix(&format!("{}:{}:", found.line, found.column)).unwrap_or(message);
    json!({
        "source": "tensorlane",
        "severity": if found.severity == Severity::Error { 1 } else { 2 },
        "code": found.code,
        "message": message.trim_start(),
        "range": { "start": position(text, start), "end": position(text, end) },
    })
}

#[cfg(test)]
mod tests {
    use tl_source::InMemoryVfs;

    use super::*;

    fn ask(view: &InMemoryVfs, method: &str, path: &str, params: Value) -> Result<Value> {
        let params = serde_json::from_value(params).unwrap();
        Batch::new(view).one(&EditorRequest { path: path.into(), method: method.into(), params })
    }

    #[test]
    fn a_version_shows_its_code_and_nothing_else() {
        let mut view = InMemoryVfs::default();
        view.add("a.tlane", "type Row { x: int }\nexternal numbers: Row\n");
        view.add("views/page.html", "<p>");
        view.add("data.csv", "secret");
        let get = |method, path: &str| ask(&view, method, path, json!({ "path": path }));
        assert_eq!(get("tensorlane/files", "").unwrap(), json!(["a.tlane"]));
        assert_eq!(get("tensorlane/views", "").unwrap(), json!(["views/page.html"]));
        assert_eq!(get("tensorlane/source", "views/page.html").unwrap(), json!("<p>"));
        for refused in ["data.csv", "../a.tlane", "absent.py"] {
            assert!(get("tensorlane/source", refused).is_err(), "{refused}");
        }
        let types = ask(&view, "tensorlane/types", "", json!({ "language": "typescript" })).unwrap();
        assert!(types.as_str().unwrap().contains("x: number | bigint"), "{types}");
    }

    #[test]
    fn broken_code_has_diagnostics_at_their_place() {
        let mut view = InMemoryVfs::default();
        view.add("a.tlane", "external numbers: { x: int }\nlet é = absent(numbers.x)\n");
        let found = ask(&view, "textDocument/diagnostic", "a.tlane", Value::Null).unwrap();
        let first = &found["items"][0];
        assert_eq!((&first["severity"], &first["range"]["start"]["line"]), (&json!(1), &json!(1)), "{found}");
        assert!(!first["message"].as_str().unwrap().contains("a.tlane:"), "{found}");
    }

    #[test]
    fn a_file_is_formatted_as_one_edit() {
        let mut view = InMemoryVfs::default();
        view.add("a.tlane", "external   numbers:{x:int}\n");
        view.add("a.py", "x=1\n");
        let edits = ask(&view, "textDocument/formatting", "a.tlane", Value::Null).unwrap();
        assert_eq!(edits[0]["range"]["start"], json!({ "line": 0, "character": 0 }));
        assert_eq!(edits[0]["newText"], "external numbers: {\n  x: int\n}\n", "{edits}");
        assert!(ask(&view, "textDocument/formatting", "a.py", Value::Null).is_err());
    }

    #[test]
    fn a_batch_sends_and_compiles_only_so_much() {
        let mut view = InMemoryVfs::default();
        view.add("large.py", vec![b'#'; TEXT as usize]);
        view.add("larger.py", vec![b'#'; TEXT as usize + 1]);
        let read = |path: &str| EditorRequest {
            path: path.into(),
            method: "tensorlane/source".into(),
            params: serde_json::from_value(Value::Null).unwrap(),
        };
        let mut batch = Batch::new(&view);
        assert!(batch.one(&read("larger.py")).unwrap_err().to_string().contains("8 MiB"));
        assert!(batch.one(&read("large.py")).is_ok() && batch.one(&read("large.py")).is_ok());
        assert!(batch.one(&read("large.py")).unwrap_err().to_string().contains("16 MiB"));

        view.add("a.tlane", "external numbers: { x: int }\n");
        let error = ask(&view, "textDocument/diagnostic", "a.tlane", Value::Null).unwrap_err();
        assert!(error.to_string().contains("too much source"), "{error}");
        let error = ask(&view, "textDocument/diagnostic", "larger.py", Value::Null).unwrap_err();
        assert!(error.to_string().contains("8 MiB"), "{error}");
    }

    #[test]
    fn every_kind_of_answer_counts_toward_the_batch() {
        let mut view = InMemoryVfs::default();
        view.add("a.tlane", "let b = absent(1)\n");
        view.add("views/page.html", "<p>");
        view.add("tl.toml", "[app.rater]\nentry = \"app.py\"\n");
        view.add("app.py", "");
        let asked = |method: &str, path: &str| EditorRequest {
            path: path.into(),
            method: method.into(),
            params: serde_json::from_value(Value::Null).unwrap(),
        };
        for (method, path) in [
            ("tensorlane/files", ""),
            ("tensorlane/views", ""),
            ("tensorlane/apps", ""),
            ("textDocument/diagnostic", "a.tlane"),
        ] {
            let mut batch = Batch::new(&view);
            let answer = batch.answer(&asked(method, path));
            assert!(answer["result"].to_string().len() > 2, "{method}: {answer}");
            assert!(BATCH - batch.left >= answer["result"].to_string().len() as u64, "{method}");
            let used = BATCH - batch.left;
            batch.left = used - 1;
            let answer = batch.answer(&asked(method, path));
            assert!(answer["error"].as_str().unwrap().contains("16 MiB"), "{method}: {answer}");
        }
        let mut batch = Batch::new(&view);
        assert!(batch.answer(&asked("absent", ""))["error"].is_string());
        assert!(batch.left < BATCH, "an error is an answer too");
    }

    #[test]
    fn places_count_like_editors_do() {
        assert_eq!(position("a\né𝄞b", 9 - 1), json!({ "line": 1, "character": 3 }));
        assert_eq!(position("", 0), json!({ "line": 0, "character": 0 }));
    }
}
