//! The archived source of a run. A local project has it in Git, and a server reads it for its clients.
use std::path::Path;

use serde_json::{Value, json};
use tl_api::{EditorRequest, Json, Revision, RunInfo, RunState};
use tl_client::Project;
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
use tl_repo::{GitRepository, Repository};
use tl_run::GitRevision;
use tl_source::Vfs;

use super::fault;

const MAX_FILE: u64 = 1 << 20;
/// Files in one answer.
const FILES: usize = 256;

/// What to read of it.
pub(crate) enum Wanted {
    /// Names of its files, after one of them.
    Files {
        after: Option<String>,
    },
    File(String),
    /// Where the operation is that failed.
    Failure,
}

/// What an editor shows. Sources of dependencies are in their own projects.
pub(crate) fn shown(path: &str) -> bool {
    let kinds = [".tlane", ".py", ".pyi", ".rs"];
    !path.starts_with('@') && repo_path(path).is_ok() && kinds.iter().any(|kind| path.ends_with(kind))
}

/// One page of names, which come in order.
fn page(paths: impl IntoIterator<Item = String>, after: Option<&str>) -> Value {
    let paths = paths.into_iter();
    let mut rest = paths.filter(|path| shown(path) && after.is_none_or(|after| path.as_str() > after));
    let files: Vec<_> = rest.by_ref().take(FILES).collect();
    let next = rest.next().and_then(|_| files.last());
    json!({ "files": files, "next": next })
}

pub(super) fn local(root: &Path, info: RunInfo, wanted: Wanted) -> Result<Value> {
    let sha = GitRevision::parse(&info.git_sha)?;
    let view = GitRepository::open(root)?.at_commit(&sha, &Map::new())?;
    match wanted {
        Wanted::Files { after } => Ok(page(view.paths(), after.as_deref())),
        Wanted::File(file) => {
            let mut text = Vec::new();
            view.copy_file(&file, MAX_FILE, &mut text)?;
            Ok(String::from_utf8(text).map_err(|_| invalid(format!("{file} is not UTF-8")))?.into())
        }
        Wanted::Failure => {
            let Some(node) = info.failed_node else { return Ok(Value::Null) };
            let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
            let ask = json!({ "node": node });
            tl_lsp::Editor::default().request(&mut frontend, &view, "", "tensorlane/operation", &ask)
        }
    }
}

/// The version that a run made, which is how a server finds the source of the run.
pub(crate) fn version(info: &RunInfo) -> Result<&String> {
    let made = match &info.progress.state {
        RunState::Succeeded(commit) | RunState::Partial(commit) => Some(commit),
        _ => info.failed_commit.as_ref(),
    };
    let run = &info.progress.run;
    made.ok_or_else(|| Error::NotFound(format!("run {run} has made no version whose source could be read")))
}

pub(super) async fn remote(project: &Project, info: RunInfo, wanted: Wanted) -> Result<Value> {
    let (method, path, params) = match &wanted {
        Wanted::Files { .. } => ("tensorlane/files", "", json!({})),
        Wanted::File(file) => ("tensorlane/source", file.as_str(), json!({ "path": file })),
        Wanted::Failure => match &info.failed_node {
            Some(node) => ("tensorlane/operation", "", json!({ "node": node })),
            None => return Ok(Value::Null),
        },
    };
    let params: Json = serde_json::from_value(params).map_err(runtime)?;
    let request = EditorRequest { path: path.into(), method: method.into(), params };
    let code = project.code().at(Revision::Commit(version(&info)?.clone()));
    let answer = code.editor(vec![request]).await.map_err(fault)?.pop();
    let mut answer = answer.ok_or_else(|| runtime("the server answered no request"))?;
    if let Some(error) = answer["error"].as_str() {
        return Err(invalid(error));
    }
    let result = answer["result"].take();
    match wanted {
        Wanted::Files { after } => {
            let paths: Vec<String> = serde_json::from_value(result).map_err(runtime)?;
            Ok(page(paths, after.as_deref()))
        }
        Wanted::File(file) => text_of(&file, result),
        Wanted::Failure => Ok(result),
    }
}

/// The text of a file that a server sent.
fn text_of(file: &str, sent: Value) -> Result<Value> {
    match &sent {
        Value::String(text) if text.len() as u64 <= MAX_FILE => Ok(sent),
        Value::String(_) => Err(invalid(format!("{file} is larger than 1 MiB"))),
        _ => Err(runtime(format!("the server sent no text for {file}"))),
    }
}

#[test]
fn a_file_is_too_large_only_if_there_is_text() {
    let largest = "x".repeat(MAX_FILE as usize);
    let says = |sent| text_of("a.py", sent).unwrap_err().to_string();
    assert!(says(json!(format!("{largest}x"))).contains("larger than 1 MiB"));
    for sent in [Value::Null, json!(1), json!({ "text": "x" })] {
        assert!(says(sent.clone()).contains("sent no text for a.py"), "{sent}");
    }
    assert_eq!(text_of("a.py", json!(largest)).unwrap(), json!(largest));
}

#[test]
fn files_come_in_pages_without_what_no_editor_shows() {
    let mut paths: Vec<_> = (0..FILES + 1).map(|at| format!("f{at:04}.py")).collect();
    paths.splice(0..0, ["@lib/a.py", "../a.py", ".env"].map(String::from));
    let first = page(paths.clone(), None);
    let next = first["next"].as_str().unwrap();
    assert_eq!((first["files"].as_array().unwrap().len(), &first["files"][0]), (FILES, &json!("f0000.py")));
    assert_eq!(page(paths, Some(next)), json!({ "files": ["f0256.py"], "next": null }));
}
