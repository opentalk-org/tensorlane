use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{Receiver, channel},
    thread,
    time::Duration,
};
use tempfile::{TempDir, tempdir};

#[path = "lsp/roles.rs"]
mod roles;

struct Editor {
    dir: TempDir,
    child: Child,
    input: ChildStdin,
    output: Receiver<Value>,
    uri: String,
    token_types: Value,
}

impl Editor {
    fn start(setup: impl FnOnce(&std::path::Path, &mut Command)) -> Self {
        Self::launch(false, setup)
    }
    fn launch(watch: bool, setup: impl FnOnce(&std::path::Path, &mut Command)) -> Self {
        let dir = tempdir().unwrap();
        let root = dir.path();
        assert!(Command::new("git").args(["init", "-q"]).current_dir(root).status().unwrap().success());
        let path = root.join("main.tlane");
        fs::write(&path, "let x=[1]").unwrap();
        let uri = format!("file://{}", path.display());
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tl"));
        setup(root, &mut cmd);
        let mut child =
            cmd.arg("lsp").current_dir(root).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let input = child.stdin.take().unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let (sender, output) = channel();
        thread::spawn(move || {
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap() == 0 {
                    break;
                }
                let size = header.trim().strip_prefix("Content-Length: ").unwrap().parse().unwrap();
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(line, "\r\n");
                let mut body = vec![0; size];
                reader.read_exact(&mut body).unwrap();
                if sender.send(serde_json::from_slice(&body).unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut editor = Self { dir, child, input, output, uri, token_types: Value::Null };
        editor.send(json!({"id":1,"method":"initialize","params":{
            "initializationOptions":{"tensorlane":{"watchFiles":watch}}
        }}));
        let reply = editor.reply(1);
        let capabilities = &reply["result"]["capabilities"];
        assert_eq!(capabilities["textDocumentSync"], 1);
        editor.token_types = capabilities["semanticTokensProvider"]["legend"]["tokenTypes"].clone();
        editor
    }
    fn send(&mut self, message: Value) {
        let body = message.to_string();
        write!(self.input, "Content-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    }
    fn reply(&self, id: impl Into<Value>) -> Value {
        let message = self.output.recv_timeout(Duration::from_secs(8)).expect("LSP reply");
        assert_eq!(message["id"], id.into(), "{message}");
        message
    }
    fn diagnostics(&mut self, id: impl Into<Value>) {
        self.send(json!({"id":id.into(),"method":"textDocument/diagnostic","params":{"textDocument":{"uri":self.uri}}}));
    }
    fn open(&mut self) {
        self.send(json!({"method":"textDocument/didOpen","params":{"textDocument":{"uri":self.uri,"text":"let x=missing","version":2}}}));
    }
    fn edit(&mut self, version: i64) {
        self.send(json!({"method":"textDocument/didChange","params":{"textDocument":{"uri":self.uri,"version":version},"contentChanges":[{"text":"let x=[1]"}]}}));
    }
    fn stop(mut self) {
        self.send(json!({"id":99,"method":"shutdown"}));
        assert_eq!(self.reply(99)["result"], Value::Null);
        self.send(json!({"method":"exit"}));
        assert!(self.child.wait().unwrap().success());
        assert!(self.output.recv_timeout(Duration::from_secs(1)).is_err());
    }
}

impl Drop for Editor {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn editor_uses_unsaved_buffers_and_drops_stale_versions() {
    let mut editor = Editor::start(|_, _| {});
    editor.open();
    editor.diagnostics(2);
    editor.edit(1);
    assert_eq!(editor.reply(2)["result"]["items"][0]["code"], "binding");
    editor.send(json!({"method":"textDocument/didClose","params":{"textDocument":{"uri":editor.uri}}}));
    editor.diagnostics(3);
    assert_eq!(editor.reply(3)["result"]["items"], json!([]));
    editor.stop();
}

#[cfg(unix)]
fn observe_git(watch: bool) -> Editor {
    use std::{env, os::unix::fs::PermissionsExt};
    Editor::launch(watch, |root, cmd| {
        let shim = root.join("git");
        fs::write(
            &shim,
            r#"#!/bin/sh
echo called >>.git/discoveries
if test -p .git/hold; then
    read -r signal < .git/hold || exit 1
fi
PATH="$REAL_PATH" exec git "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(shim, fs::Permissions::from_mode(0o755)).unwrap();
        let path = env::var_os("PATH").unwrap();
        cmd.env("REAL_PATH", &path).env(
            "PATH",
            env::join_paths(std::iter::once(root.to_path_buf()).chain(env::split_paths(&path))).unwrap(),
        );
    })
}

#[cfg(unix)]
#[test]
fn watched_tabs_reuse_clean_sources_and_invalidate_changes() {
    let mut editor = observe_git(true);
    let marker = editor.dir.path().join(".git/discoveries");
    let data = editor.dir.path().join("data.tlane");
    fs::write(&data, "let source=[1]").unwrap();
    fs::write(editor.dir.path().join("main.tlane"), "import \"data.tlane\" as d\nlet x=d.source").unwrap();
    editor.diagnostics(2);
    assert_eq!(editor.reply(2)["result"]["items"], json!([]));
    fs::remove_file(&marker).unwrap();
    let uri = editor.uri.replace("/main.tlane", "/data.tlane");
    let close = json!({"method":"textDocument/didClose","params":{"textDocument":{"uri":uri}}});
    for (id, text) in [(3, "let source=[1]"), (5, "let other=[1]")] {
        editor.send(json!({"method":"textDocument/didOpen",
            "params":{"textDocument":{"uri":uri,"text":text,"version":1}}}));
        editor.diagnostics(id);
        let response = editor.reply(id);
        if id == 3 {
            assert_eq!(response["result"]["items"], json!([]));
        } else {
            assert_eq!(response["result"]["items"][0]["code"], "binding");
        }
        editor.send(close.clone());
        editor.diagnostics(id + 1);
        assert_eq!(editor.reply(id + 1)["result"]["items"], json!([]));
    }
    assert!(!marker.exists(), "Switching tabs repeated repository discovery");
    fs::write(data, "let other=[1]").unwrap();
    editor.send(
        json!({"method":"workspace/didChangeWatchedFiles","params":{"changes":[{"uri":uri,"type":2}]}}),
    );
    editor.diagnostics(7);
    assert_eq!(editor.reply(7)["result"]["items"][0]["code"], "binding");
    assert!(marker.exists());
    editor.stop();
}

#[test]
fn dependency_save_before_watch_event_rechecks_the_current_buffer() {
    let mut editor = Editor::launch(true, |_, _| {});
    let data = editor.dir.path().join("data.tlane");
    fs::write(&data, "let old = [1]").unwrap();
    editor.diagnostics(2);
    assert_eq!(editor.reply(2)["result"]["items"], json!([]));
    fs::write(&data, "let updated = [1,2]").unwrap();
    // The dependency already changed on disk but the watcher has not notified
    // us yet. Keep the editor overlay across rediscovery of the working tree.
    let uri = editor.uri.clone();
    editor.send(json!({"method":"textDocument/didOpen","params":{"textDocument":{
        "uri":uri,"text":"import \"data.tlane\" as d\nlet x=d.updated","version":1}}}));
    let graph = |id| {
        json!({"method":"tensorlane/graph","id":id,
        "params":{"textDocument":{"uri":uri},"includeDiagnostics":true}})
    };
    editor.send(graph(3));
    let reply = editor.reply(3);
    assert!(reply["result"]["nodes"].is_array(), "{reply}");
    editor.send(json!({"method":"textDocument/didChange","params":{"textDocument":{"uri":uri,"version":2},
        "contentChanges":[{"text":"import \"data.tlane\" as d\nlet x=d.missing"}]}}));
    editor.send(graph(4));
    let issue = &editor.reply(4)["result"]["diagnostic"];
    assert_eq!(issue["file"], "main.tlane");
    assert_eq!(issue["code"], "binding");
    editor.stop();
}

// Hold one real snapshot discovery open, avoiding races against fast compilers.
#[cfg(unix)]
fn blocked() -> (Editor, fs::File) {
    let mut editor = observe_git(false);
    editor.open();
    // Opening the write end completes only once the real worker has entered
    // Git discovery. Unlink the FIFO before releasing this one invocation.
    let pipe = editor.dir.path().join(".git/hold");
    assert!(Command::new("mkfifo").arg(&pipe).status().unwrap().success());
    let (writer, ready) = channel();
    let path = pipe.clone();
    thread::spawn(move || {
        let _ = writer.send(fs::OpenOptions::new().write(true).open(path));
    });
    editor.diagnostics("2");
    let gate = ready.recv_timeout(Duration::from_secs(4)).expect("worker did not start").unwrap();
    fs::remove_file(pipe).unwrap();
    (editor, gate)
}

#[cfg(unix)]
#[test]
fn cancel_active_and_queued_requests_while_git_is_blocked() {
    let (mut editor, mut gate) = blocked();
    editor.diagnostics(2);
    for id in [json!(2), json!("2")] {
        editor.send(json!({"method":"$/cancelRequest","params":{"id":id}}));
        assert_eq!(editor.reply(id)["error"]["code"], -32800);
    }
    editor.send(json!({"method":"$/cancelRequest","params":{"id":"2"}}));
    editor.diagnostics("2");
    writeln!(gate, "continue").unwrap();
    assert_eq!(editor.reply("2")["result"]["items"][0]["code"], "binding");
    editor.stop();
}

#[cfg(unix)]
#[test]
fn changing_text_withdraws_stale_results_and_keeps_the_latest_version() {
    let (mut editor, mut gate) = blocked();
    editor.diagnostics(3);
    editor.edit(3);
    assert_eq!(editor.reply("2")["error"]["code"], -32801);
    assert_eq!(editor.reply(3)["error"]["code"], -32801);
    editor.edit(2);
    editor.diagnostics(4);
    writeln!(gate, "continue").unwrap();
    assert_eq!(editor.reply(4)["result"]["items"], json!([]));
    editor.stop();
}

const SQL_SOURCE: &str = r#"let data = [1]
let out = sql`SELECT value, '${data}' AS literal -- ${data}
FROM ${data} /* ${data} */`
"#;

#[test]
fn sql_references_and_rename_only_touch_interpolated_tables() {
    let mut editor = Editor::start(|root, _| {
        fs::write(root.join("main.tlane"), SQL_SOURCE).unwrap();
    });
    let cursor = json!({"uri":editor.uri});
    editor.diagnostics(10);
    assert_eq!(editor.reply(10)["result"]["items"], json!([]));
    let params = json!({
        "textDocument":cursor,
        "position":{"line":0,"character":5},
        "context":{"includeDeclaration":true},
        "newName":"fresh",
    });
    editor.send(json!({"id":11,"method":"textDocument/references","params":params}));
    let refs = editor.reply(11);
    let locations = refs["result"].as_array().unwrap();
    assert_eq!(locations.len(), 2, "SQL comment or literal became a reference: {refs}");
    let expected = [json!({"line":0,"character":4}), json!({"line":2,"character":7})];
    for position in &expected {
        assert!(locations.iter().any(|r| r["range"]["start"] == *position), "{refs}");
    }
    editor.send(json!({"id":12,"method":"textDocument/rename","params":params}));
    let edits = editor.reply(12);
    let changes = edits["result"]["changes"][&editor.uri].as_array().expect("checked rename");
    assert_eq!(changes.len(), 2, "edited SQL string or comment: {edits}");
    for position in &expected {
        assert!(
            changes.iter().any(|r| r["range"]["start"] == *position && r["newText"] == "fresh"),
            "{edits}"
        );
    }
    editor.stop();
}

#[test]
fn checked_rename_updates_two_import_aliases_in_one_file() {
    let mut editor = Editor::start(|root, _| {
        fs::write(root.join("data.tlane"), "let source=[1, 2]").unwrap();
        fs::write(
            root.join("main.tlane"),
            "import \"data.tlane\" as a\nimport \"data.tlane\" as b\nlet one=a.source\nlet two=b.source",
        )
        .unwrap();
    });
    editor.diagnostics(20);
    assert_eq!(editor.reply(20)["result"]["items"], json!([]));
    let params = json!({
        "textDocument":{"uri":editor.uri},
        "position":{"line":2,"character":11},
        "newName":"renamed"
    });
    editor.send(json!({"id":21,"method":"textDocument/rename","params":params}));
    let edits = editor.reply(21);
    assert!(edits.get("error").is_none(), "multiple aliases blocked a graph-preserving rename: {edits}");
    let files = edits["result"]["changes"].as_object().unwrap();
    let declaration = editor.uri.replace("/main.tlane", "/data.tlane");
    assert_eq!(files.len(), 2);
    assert_eq!(files[&declaration].as_array().unwrap().len(), 1);
    let changes = files[&editor.uri].as_array().unwrap();
    assert_eq!(changes.len(), 2);
    for line in [2, 3] {
        assert!(
            changes.iter().any(|r| r["range"]["start"] == json!({"line":line,"character":10})
                && r["range"]["end"] == json!({"line":line,"character":16})
                && r["newText"] == "renamed"),
            "{edits}"
        );
    }
    editor.stop();
}

#[test]
fn sql_literals_and_comments_have_no_live_editor_target() {
    let mut editor = Editor::start(|root, _| {
        fs::write(root.join("main.tlane"), SQL_SOURCE).unwrap();
    });
    let cursor = json!({"uri":editor.uri});
    let mut id = 31;
    for (line, character, linked) in [(2, 8, true), (1, 32, false), (1, 55, false), (2, 19, false)] {
        let params = json!({"textDocument":cursor,"position":{"line":line,"character":character}});
        for method in ["textDocument/hover", "textDocument/definition", "tensorlane/target"] {
            editor.send(json!({"id":id,"method":method,"params":params}));
            let response = editor.reply(id);
            let result = response.get("result").expect("editor reply");
            assert_eq!(!result.is_null(), linked, "{method} at {line}:{character}: {response}");
            id += 1;
        }
    }
    editor.stop();
}

#[test]
fn column_token_ignores_unrelated_binding_before_and_after_diagnostics() {
    let mut editor = Editor::launch(true, |root, _| {
        fs::write(root.join("ops.py"), "def inc(x: int) -> int:\n    return x + 1\n").unwrap();
        fs::write(
            root.join("main.tlane"),
            "from \"ops.py\" import inc\nlet value=[2]\nlet rows=[1]\nlet out=inc(rows.value)",
        )
        .unwrap();
    });
    let params = json!({"textDocument":{"uri":editor.uri}});
    editor.send(json!({"id":50,"method":"textDocument/semanticTokens/full","params":params}));
    let before = editor.reply(50);
    editor.diagnostics(51);
    assert_eq!(editor.reply(51)["result"]["items"], json!([]));
    editor.send(json!({"id":52,"method":"textDocument/semanticTokens/full","params":params}));
    let after = editor.reply(52);
    for reply in [&before, &after] {
        let data = reply["result"]["data"].as_array().unwrap();
        // The last two tokens in inc(rows.value) are the column name and ')'.
        let tokens = data.as_chunks::<5>().0;
        let column = &tokens[tokens.len() - 2];
        assert_eq!(column[2], 5);
        let role = column[3].as_u64().unwrap() as usize;
        assert_eq!(editor.token_types[role], "property", "rows.value resolved as a bare binding");
    }
    assert_eq!(before["result"], after["result"]);
    editor.stop();
}
