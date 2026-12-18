//! One reader for control messages and one compiler with a reusable syntax
//! cache. A withdrawn request gets one reply even if the compiler is busy.
use super::{Frontend, Map, Path, Result, Vfs, WorkingTree, invalid, json, locks, runtime};
use serde_json::Value;
use std::{
    collections::VecDeque,
    io::{self, BufRead, Write},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use url::Url;

type Buffers = Map<String, (i64, Arc<String>)>;

struct Job {
    id: Value,
    file: String,
    method: String,
    params: Value,
    cancelled: AtomicBool,
}

impl Job {
    fn affected(&self, file: &str) -> bool {
        // Formatting is local. Diagnostics, navigation and semantic tokens
        // can depend on definitions in another open file.
        self.file == file || self.method != "textDocument/formatting"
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
        self.base.read(path)
    }
}

fn request(input: &mut impl BufRead) -> Result<Option<Value>> {
    let mut length = None;
    loop {
        let mut line = String::new();
        if input.read_line(&mut line).map_err(runtime)? == 0 {
            return Ok(None);
        }
        if line.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("Content-Length")
        {
            length = v.trim().parse::<usize>().ok();
        }
    }
    let size =
        length.filter(|n| *n <= 64 * 1024 * 1024).ok_or_else(|| invalid("invalid LSP frame length"))?;
    let mut body = vec![0; size];
    input.read_exact(&mut body).map_err(runtime)?;
    serde_json::from_slice(&body).map(Some).map_err(runtime)
}

fn document(root: &Path, params: &Value) -> Result<String> {
    let uri = Url::parse(params["textDocument"]["uri"].as_str().unwrap_or("")).map_err(runtime)?;
    let path = uri.to_file_path().map_err(|_| invalid("expected file URI"))?;
    path.strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .filter(|s| tl_core::repo_path(s).is_ok() && !s.starts_with('@'))
        .map(str::to_owned)
        .ok_or_else(|| invalid("expected a visible project document"))
}

fn error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

fn result(id: &Value, value: Value) -> Value {
    let mut reply = json!({"jsonrpc":"2.0","id":id});
    reply["result"] = value;
    reply
}

fn send(reply: &str) -> Result<()> {
    let mut output = io::stdout().lock();
    write!(output, "Content-Length: {}\r\n\r\n{reply}", reply.len()).map_err(runtime)?;
    output.flush().map_err(runtime)
}

#[derive(Default)]
struct State {
    buffers: Arc<Buffers>,
    pending: VecDeque<Arc<Job>>,
    active: Option<Arc<Job>>,
    // Only reuse a checkout when the client promises file notifications.
    watched: bool,
    revision: u64,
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

    fn edit(&mut self, method: &str, file: String, mut params: Value) -> Result<Vec<Value>> {
        let doc = &params["textDocument"];
        let current = self.buffers.get(&file);
        if method == "textDocument/didClose" {
            if current.is_none() {
                return Ok(vec![]);
            }
            Arc::make_mut(&mut self.buffers).remove(&file);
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
            Arc::make_mut(&mut self.buffers).insert(file.clone(), (version, Arc::new(text)));
        }
        self.revision += 1;
        if method != "textDocument/didChange" {
            self.disk += 1;
        }
        Ok(self.cancel(|job| job.affected(&file), -32801, "Content modified"))
    }

    fn accept(&mut self, root: &Path, mut message: Value) -> Result<Vec<Value>> {
        let params = message.get_mut("params").map(Value::take).unwrap_or_default();
        let method = message["method"].as_str().unwrap_or("");
        let id = &message["id"];
        if self.shutdown {
            return Ok(vec![error(id, -32600, "Server has shut down")]);
        }
        match method {
            "initialize" => {
                self.watched = params["initializationOptions"]["tensorlane"]["watchFiles"] == true;
                let mut caps = tl_lang::capabilities();
                if params["initializationOptions"]["tensorlane"]["graphCommand"] == true {
                    caps["codeLensProvider"] = json!({"resolveProvider":false});
                }
                return Ok(vec![result(id, json!({"capabilities":caps}))]);
            }
            "workspace/didChangeWatchedFiles" | "textDocument/didSave" => {
                self.revision += 1;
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
                let file = document(root, &params)?;
                return self.edit(method, file, params);
            }
            _ if id.is_null() => return Ok(vec![]),
            _ => {}
        }
        let file = document(root, &params)?;
        if self.pending.len() >= 64 {
            return Ok(vec![error(id, -32802, "Server busy, retry request")]);
        }
        self.pending.push_back(Arc::new(Job {
            id: id.clone(),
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
    fn listen(&self, root: &Path) -> Result<u8> {
        let mut input = io::stdin().lock();
        while let Some(message) = request(&mut input)? {
            let mut state = self.state.lock().unwrap();
            if message["method"] == "exit" {
                return Ok(u8::from(!state.shutdown));
            }
            let id = message["id"].clone();
            let replies = match state.accept(root, message) {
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

    fn work(&self, root: &Path) -> Result<()> {
        let mut frontend = Frontend::new(tl_sql::validate_view);
        let mut checkout = None;
        let mut analyzed = None;
        let mut editor = tl_lang::Editor::default();
        loop {
            let (job, buffers, watched, disk, revision) = {
                let state = self.state.lock().unwrap();
                let mut state = self.ready.wait_while(state, |s| s.pending.is_empty() && !s.closed).unwrap();
                let Some(job) = state.pending.pop_front() else { return Ok(()) };
                state.active = Some(job.clone());
                (job, state.buffers.clone(), state.watched, state.disk, state.revision)
            };
            // Never hold the session lock while reading Git or compiling.
            let response = (|| {
                job.ensure_current()?;
                if !watched || checkout.as_ref().is_none_or(|(epoch, _)| *epoch != disk) {
                    let mut tree = WorkingTree::discover(root)?;
                    job.ensure_current()?;
                    locks::mount(&mut tree, false)?;
                    checkout = Some((disk, tree));
                }
                let tree = &checkout.as_ref().unwrap().1;
                if !tree.contains(&job.file) {
                    return Err(invalid("expected a visible project document"));
                }
                if !watched || analyzed != Some(revision) {
                    editor = tl_lang::Editor::default();
                    analyzed = Some(revision);
                }
                let overlay = Overlay { base: tree, buffers: &buffers, job: &job };
                editor.request(&mut frontend, &overlay, &job.file, &job.method, &job.params)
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

pub(super) fn serve(root: &Path) -> Result<u8> {
    let session = Session::default();
    thread::scope(|scope| {
        let worker = thread::Builder::new()
            .name("tl-editor".into())
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, || session.work(root))
            .map_err(runtime)?;
        let status = session.listen(root);
        session.state.lock().unwrap().closed = true;
        session.ready.notify_one();
        worker.join().map_err(|_| invalid("editor worker stopped"))??;
        status
    })
}
