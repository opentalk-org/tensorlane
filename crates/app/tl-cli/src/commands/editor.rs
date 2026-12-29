//! `tl __editor`: reads for an editor, one JSON line for each request and each answer. An editor runs, cancels
//! and tags with the commands that everybody has.
use std::io::{self, BufRead, Read};

use serde::Deserialize;
use serde_json::{Value, json};
use tl_api::{HistoryEntry, Inspection};
use tl_core::{Error, Map, Result, invalid, repo_path, runtime};
use tl_repo::{GitRepository, Repository};
use tl_run::GitRevision;
use tl_source::Vfs;
use tokio::sync::mpsc;

use super::run::order;
use crate::{args::SelectionArgs, output::emit, place::Place, settings::Selected, source::blocking};

/// Of one request.
const MAX_LINE: u64 = 1 << 20;
const MAX_FILE: u64 = 1 << 20;
/// Versions of a branch, and files of a version, in one answer.
const HISTORY: u32 = 40;
const FILES: usize = 256;
const BRANCHES: usize = 256;

#[derive(Deserialize)]
struct Message {
    id: u64,
    #[serde(flatten)]
    request: Request,
}

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
enum Request {
    Project,
    Tables { commit: String, after: Option<String> },
    Tags { after: Option<(String, String)> },
    Failures { prefix: String, after: Option<(String, String)> },
    History { branches: Vec<String> },
    HistoryPage { start: String },
    Plan { target: String, cache: Option<String>, from: Option<String> },
    Status { run: Option<String> },
    Source(Source),
    Inspect { statement: String, read: Inspection },
}

/// The files of a run's source, one of them, or where its failed operation is.
#[derive(Deserialize)]
struct Source {
    run: String,
    file: Option<String>,
    after: Option<String>,
    #[serde(default)]
    failure: bool,
}

/// What an editor shows. Sources of dependencies are in their own projects.
fn shown(path: &str) -> bool {
    let kinds = [".tlane", ".py", ".pyi", ".rs"];
    !path.starts_with('@') && repo_path(path).is_ok() && kinds.iter().any(|kind| path.ends_with(kind))
}

async fn source(place: &dyn Place, selected: &Selected, ask: Source) -> Result<Value> {
    let Source { run, file, after, failure } = ask;
    let mixed = file.is_some() && after.is_some() || failure && (file.is_some() || after.is_some());
    if mixed || file.as_deref().is_some_and(|file| !shown(file)) {
        return Err(invalid("expected a pipeline or operator source file"));
    }
    let info = place.run_info(Some(&run)).await?;
    let root = selected.root.clone();
    blocking(move || {
        let sha = GitRevision::parse(&info.git_sha)?;
        let view = GitRepository::open(&root)?.at_commit(&sha, &Map::new())?;
        if failure {
            let Some(node) = info.failed_node else { return Ok(Value::Null) };
            let mut frontend = tl_lang::Frontend::new(tl_sql::validate_view);
            let ask = json!({ "node": node });
            return tl_lsp::Editor::default().request(&mut frontend, &view, "", "tensorlane/operation", &ask);
        }
        if let Some(file) = file {
            let mut text = Vec::new();
            view.copy_file(&file, MAX_FILE, &mut text)?;
            return Ok(String::from_utf8(text).map_err(|_| invalid(format!("{file} is not UTF-8")))?.into());
        }
        let paths = view.paths().into_iter();
        let mut rest = paths.filter(|path| shown(path) && after.as_ref().is_none_or(|after| path > after));
        let files: Vec<_> = rest.by_ref().take(FILES).collect();
        let next = rest.next().and_then(|_| files.last());
        Ok(json!({ "files": files, "next": next }))
    })
    .await
}

/// The parts of a version that a comparison of branches shows.
fn brief(entry: HistoryEntry) -> Value {
    json!({
        "commit": entry.commit, "parent": entry.parent, "run_message": entry.run_message,
        "branch": entry.branch, "status": entry.status, "completed_rows": entry.completed_rows,
        "created_at": entry.created_at, "git_sha": entry.git_sha, "run_id": entry.run_id,
    })
}

async fn project(place: &dyn Place, branch: String) -> Result<Value> {
    let refs = place.branches().await?;
    if refs.len() > BRANCHES {
        return Err(invalid(format!("more than {BRANCHES} branches, use tl branch")));
    }
    let history = match refs.iter().any(|head| head.name == branch) {
        true => place.log(None, HISTORY).await?,
        false => Vec::new(),
    };
    let status = match place.run_info(None).await {
        Ok(info) => Some(info),
        Err(Error::NotFound(_)) => None,
        Err(error) => return Err(error),
    };
    let resources = place.resources().await?;
    Ok(json!({
        "branch": branch, "refs": refs, "history": history, "status": status, "health": resources.health,
        "capacity": {
            "execution": resources.execution_slots, "available": resources.available_slots,
            "queries": resources.query_slots, "available_queries": resources.available_queries,
        },
    }))
}

async fn answer(place: &dyn Place, selected: &Selected, request: Request) -> Result<Value> {
    Ok(match request {
        Request::Project => project(place, selected.branch()).await?,
        Request::Tables { commit, after } => json!(place.tables(&commit, after).await?),
        Request::Tags { after } => json!(place.tags(after).await?),
        Request::Failures { prefix, after } => json!(place.failures(&prefix, after).await?),
        Request::History { branches } => {
            if branches.len() > 8 {
                return Err(invalid("select at most eight additional branches"));
            }
            let mut rows = Vec::new();
            for branch in branches {
                rows.extend(place.log(Some(&branch), HISTORY).await?.into_iter().map(brief));
            }
            Value::Array(rows)
        }
        Request::HistoryPage { start } => json!(place.log(Some(&start), HISTORY).await?),
        Request::Plan { target, cache, from } => {
            let args = SelectionArgs { target, names: Vec::new(), from, cache };
            json!(place.plan(order(selected, args, false).await?).await?)
        }
        Request::Status { run } => json!(place.run_info(run.as_deref()).await?),
        Request::Source(ask) => source(place, selected, ask).await?,
        Request::Inspect { statement, read } => {
            let found = place.inspect(statement, read).await?;
            let columns = found.columns.iter().map(|(name, ty)| json!({ "name": name, "type": ty }));
            let columns: Vec<_> = columns.collect();
            json!({ "snapshot": found.snapshot, "columns": columns, "rows": found.rows })
        }
    })
}

/// Requests as they arrive. An endless line, or one that input ends in, is no request.
fn requests() -> Result<mpsc::Receiver<String>> {
    let (send, lines) = mpsc::channel(4);
    let read = move || {
        let mut input = io::stdin().lock();
        loop {
            let mut line = String::new();
            match input.by_ref().take(MAX_LINE).read_line(&mut line) {
                Ok(read) if read > 0 && line.ends_with('\n') && send.blocking_send(line).is_ok() => {}
                _ => return,
            }
        }
    };
    // Its thread may outlive the command, whose end must not wait for it.
    std::thread::Builder::new().name("stdin".into()).spawn(read).map_err(runtime)?;
    Ok(lines)
}

pub(crate) async fn editor(place: &dyn Place, selected: &Selected) -> Result<u8> {
    let mut lines = requests()?;
    while let Some(line) = lines.recv().await {
        let Message { id, request } = serde_json::from_str(&line)
            .map_err(|error| invalid(format!("invalid editor request: {error}")))?;
        let reply = match answer(place, selected, request).await {
            Ok(result) => json!({ "id": id, "result": result }),
            // The editor starts another process where this one may be what failed.
            Err(error) => {
                let reconnect = matches!(error, Error::Runtime(_));
                json!({ "id": id, "error": error.to_string(), "reconnect": reconnect })
            }
        };
        emit(|out| writeln!(out, "{reply}"))?;
    }
    Ok(0)
}
