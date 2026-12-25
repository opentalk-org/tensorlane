//! One reader for control messages and one compiler with a reusable syntax
//! cache. A withdrawn request gets one reply even if the compiler is busy.
//! Each document belongs to the project whose `tl.toml` is nearest above it,
//! so an editor may open a folder that holds several projects.
use super::{Frontend, Map, Path, Result, Vfs, WorkingTree, invalid, json, locks, runtime};
use serde_json::Value;
use std::{
    cell::Cell,
    collections::VecDeque,
    io,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use url::Url;

mod wire;
use wire::{error, request, result, send};

type Buffers = Map<String, (i64, Arc<String>)>;
/// Checkouts kept between requests, most recently used last.
const OPEN_PROJECTS: usize = 8;

// Opening a saved sibling or closing a clean tab does not change the
// compiler's inputs. Compare only inserted/replaced/removed buffers. A
// failed stamped read requires rediscovery (e.g. a newly created file).
fn same_sources(tree: &WorkingTree, old: &Arc<Buffers>, new: &Arc<Buffers>) -> Result<bool> {
    if Arc::ptr_eq(old, new) {
        return Ok(true);
    }
    let mut same = true;
    for (name, (_, text)) in new.iter() {
        same &= match old.get(name) {
            Some((_, before)) => Arc::ptr_eq(before, text) || before == text,
            None => tree.read(name)? == text.as_bytes(),
        };
    }
    for (name, (_, before)) in old.iter() {
        if !new.contains_key(name) {
            same &= tree.read(name)? == before.as_bytes();
        }
    }
    Ok(same)
}

struct Job {
    id: Value,
    project: PathBuf,
    file: String,
    method: String,
    params: Value,
    cancelled: AtomicBool,
}

impl Job {
    fn affected(&self, project: &Path, file: &str) -> bool {
        // Formatting is local. Diagnostics, navigation and semantic tokens
        // can depend on definitions in another open file of the project.
        self.project == project && (self.file == file || self.method != "textDocument/formatting")
    }

    fn ensure_current(&self) -> Result<()> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(invalid("editor request cancelled"));
        }
        Ok(())
    }
}

struct Overlay<'a> {
    base: &'a WorkingTree,
    buffers: &'a Buffers,
    job: &'a Job,
    failed_read: Cell<bool>,
}
impl Vfs for Overlay<'_> {
    fn paths(&self) -> Vec<String> {
        self.base.paths()
    }
    fn ensure_current(&self) -> Result<()> {
        self.job.ensure_current()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.ensure_current()?;
        if self.base.contains(path)
            && let Some((_, src)) = self.buffers.get(path)
        {
            return Ok(src.as_bytes().to_vec());
        }
        self.base.read(path).inspect_err(|_| {
            if self.base.contains(path) {
                self.failed_read.set(true);
            }
        })
    }
}

/// A document's project and its path inside it. `projects` remembers the
/// answer per directory, so typing does not walk the disk.
fn document(projects: &mut Map<PathBuf, PathBuf>, params: &Value) -> Result<(PathBuf, String)> {
    let uri = Url::parse(params["textDocument"]["uri"].as_str().unwrap_or("")).map_err(runtime)?;
    let path = uri.to_file_path().map_err(|_| invalid("expected file URI"))?;
    let hidden = || invalid("expected a visible project document");
    let dir = path.parent().ok_or_else(hidden)?;
    let root = match projects.get(dir) {
        Some(root) => root.clone(),
        None => {
            let root = tl_repo::project_root(dir).map_err(|_| hidden())?;
            if projects.len() >= 1024 {
                projects.clear();
            }
            projects.insert(dir.to_owned(), root.clone());
            root
        }
    };
    let file = path
        .strip_prefix(&root)
        .ok()
        .and_then(Path::to_str)
        .filter(|s| tl_core::repo_path(s).is_ok() && !s.starts_with('@'))
        .map(str::to_owned)
        .ok_or_else(hidden)?;
    Ok((root, file))
}

#[derive(Default)]
struct State {
    /// Unsaved documents of each project.
    buffers: Map<PathBuf, Arc<Buffers>>,
    /// The project of each directory a document was named in.
    projects: Map<PathBuf, PathBuf>,
    pending: VecDeque<Arc<Job>>,
    active: Option<Arc<Job>>,
    // Only reuse a checkout when the client promises file notifications.
    watched: bool,
    disk: u64,
    shutdown: bool,
    closed: bool,
}

impl State {
    fn cancel(&mut self, matches: impl Fn(&Job) -> bool, code: i32, reason: &str) -> Vec<Value> {
        let mut replies = Vec::new();
        if let Some(job) = self.active.take_if(|job| matches(job)) {
            job.cancelled.store(true, Ordering::Relaxed);
            replies.push(error(&job.id, code, reason));
        }
        self.pending.retain(|job| {
            if !matches(job) {
                return true;
            }
            replies.push(error(&job.id, code, reason));
            false
        });
        replies
    }

    fn edit(&mut self, method: &str, project: &Path, file: String, mut params: Value) -> Result<Vec<Value>> {
        let doc = &params["textDocument"];
        let buffers = self.buffers.entry(project.to_owned()).or_default();
        let current = buffers.get(&file);
        if method == "textDocument/didClose" {
            if current.is_none() {
                return Ok(vec![]);
            }
            Arc::make_mut(buffers).remove(&file);
        } else {
            let version = doc["version"].as_i64().ok_or_else(|| invalid("missing document version"))?;
            if current.is_some_and(|(v, _)| *v >= version) {
                return Ok(vec![]);
            }
            let value = if method == "textDocument/didOpen" {
                params.pointer_mut("/textDocument/text")
            } else {
                if current.is_none() {
                    return Ok(vec![]);
                }
                params.pointer_mut("/contentChanges/0/text")
            };
            let Some(Value::String(text)) = value.map(Value::take) else {
                return Err(invalid("expected full document"));
            };
            Arc::make_mut(buffers).insert(file.clone(), (version, Arc::new(text)));
        }
        Ok(self.cancel(|job| job.affected(project, &file), -32801, "Content modified"))
    }

    fn accept(&mut self, mut message: Value) -> Result<Vec<Value>> {
        let params = message.get_mut("params").map(Value::take).unwrap_or_default();
        let method = message["method"].as_str().unwrap_or("");
        let id = &message["id"];
        if self.shutdown {
            return Ok(vec![error(id, -32600, "Server has shut down")]);
        }
        match method {
            "initialize" => {
                self.watched = params["initializationOptions"]["tensorlane"]["watchFiles"] == true;
                let mut caps = tl_lsp::capabilities();
                if params["initializationOptions"]["tensorlane"]["graphCommand"] == true {
                    caps["codeLensProvider"] = json!({"resolveProvider":false});
                }
                return Ok(vec![result(id, json!({"capabilities":caps}))]);
            }
            "workspace/didChangeWatchedFiles" | "textDocument/didSave" => {
                // A new or removed tl.toml moves the files around it.
                self.projects.clear();
                self.disk += 1;
                return Ok(self.cancel(|_| true, -32801, "Workspace modified"));
            }
            "shutdown" => {
                self.shutdown = true;
                let mut replies = self.cancel(|_| true, -32800, "Request cancelled");
                replies.push(result(id, Value::Null));
                return Ok(replies);
            }
            "$/cancelRequest" => {
                return Ok(self.cancel(|job| job.id == params["id"], -32800, "Request cancelled"));
            }
            "textDocument/didOpen" | "textDocument/didChange" | "textDocument/didClose" => {
                let (project, file) = document(&mut self.projects, &params)?;
                return self.edit(method, &project, file, params);
            }
            _ if id.is_null() => return Ok(vec![]),
            _ => {}
        }
        let (project, file) = document(&mut self.projects, &params)?;
        if self.pending.len() >= 64 {
            return Ok(vec![error(id, -32802, "Server busy, retry request")]);
        }
        self.pending.push_back(Arc::new(Job {
            id: id.clone(),
            project,
            file,
            method: method.into(),
            params,
            cancelled: AtomicBool::new(false),
        }));
        Ok(vec![])
    }
}

#[derive(Default)]
struct Session {
    state: Mutex<State>,
    ready: Condvar,
}

impl Session {
    fn listen(&self) -> Result<u8> {
        let mut input = io::stdin().lock();
        while let Some(message) = request(&mut input)? {
            let mut state = self.state.lock().unwrap();
            if message["method"] == "exit" {
                return Ok(u8::from(!state.shutdown));
            }
            let id = message["id"].clone();
            let replies = match state.accept(message) {
                Ok(replies) => replies,
                Err(e) => vec![error(&id, -32602, &e.to_string())],
            };
            for reply in replies {
                if !reply["id"].is_null() {
                    send(&reply.to_string())?;
                }
            }
            if !state.pending.is_empty() {
                self.ready.notify_one();
            }
        }
        Ok(0)
    }

    fn work(&self) -> Result<()> {
        let mut frontend = Frontend::new(tl_sql::validate_view);
        let mut open: Vec<(PathBuf, Checkout)> = Vec::new();
        loop {
            let (job, buffers, watched, disk) = {
                let state = self.state.lock().unwrap();
                let mut state = self.ready.wait_while(state, |s| s.pending.is_empty() && !s.closed).unwrap();
                let Some(job) = state.pending.pop_front() else { return Ok(()) };
                state.active = Some(job.clone());
                let buffers = state.buffers.get(&job.project).cloned().unwrap_or_default();
                (job, buffers, state.watched, state.disk)
            };
            let used = match open.iter().position(|(root, _)| *root == job.project) {
                Some(index) => open.remove(index),
                None => (job.project.clone(), Checkout::default()),
            };
            if open.len() >= OPEN_PROJECTS {
                open.remove(0);
            }
            open.push(used);
            let Checkout { tree: checkout, analyzed, editor } = &mut open.last_mut().unwrap().1;
            // Never hold the session lock while reading Git or compiling.
            let mut retried = false;
            let response = (|| loop {
                job.ensure_current()?;
                let reuse = checkout
                    .as_ref()
                    .filter(|(epoch, _)| watched && *epoch == disk)
                    .and_then(|(_, tree)| same_sources(tree, analyzed, &buffers).ok());
                if reuse.is_none() {
                    let mut tree = WorkingTree::discover(&job.project)?;
                    job.ensure_current()?;
                    locks::mount(&mut tree, false)?;
                    *checkout = Some((disk, tree));
                }
                let tree = &checkout.as_ref().unwrap().1;
                if reuse != Some(true) {
                    *editor = tl_lsp::Editor::default();
                }
                *analyzed = buffers.clone();
                if !tree.contains(&job.file) {
                    return Err(invalid("expected a visible project document"));
                }
                let overlay =
                    Overlay { base: tree, buffers: &buffers, job: &job, failed_read: Cell::new(false) };
                let reply = editor.request(&mut frontend, &overlay, &job.file, &job.method, &job.params);
                if !overlay.failed_read.get() {
                    return reply;
                }
                // A tab change may race a save before its watcher event.
                // The checker can turn a failed stamped read into an ordinary
                // diagnostic. Discard that snapshot even on a successful reply.
                *checkout = None;
                if retried {
                    return reply;
                }
                retried = true;
            })();
            if job.cancelled.load(Ordering::Relaxed) {
                continue;
            }
            let reply = match response {
                Ok(value) => result(&job.id, value),
                Err(e) => error(&job.id, -32602, &e.to_string()),
            }
            .to_string();
            // The reader takes the active slot when cancelling. Exactly one
            // side may claim the reply, including during serialization.
            let mut state = self.state.lock().unwrap();
            if state.active.take().is_some() {
                send(&reply)?;
            }
        }
    }
}

/// What the compiler keeps for one project between requests.
#[derive(Default)]
struct Checkout {
    /// The files read at one disk epoch.
    tree: Option<(u64, WorkingTree)>,
    analyzed: Arc<Buffers>,
    editor: tl_lsp::Editor,
}

pub(super) fn serve() -> Result<u8> {
    let session = Session::default();
    thread::scope(|scope| {
        let worker = thread::Builder::new()
            .name("tl-editor".into())
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, || session.work())
            .map_err(runtime)?;
        let status = session.listen();
        session.state.lock().unwrap().closed = true;
        session.ready.notify_one();
        worker.join().map_err(|_| invalid("editor worker stopped"))??;
        status
    })
}
