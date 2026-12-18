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

struct Editor {
    dir: TempDir,
    child: Child,
    input: ChildStdin,
    output: Receiver<Value>,
    uri: String,
}

impl Editor {
    fn start(setup: impl FnOnce(&std::path::Path, &mut Command)) -> Self {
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
        let mut editor = Self { dir, child, input, output, uri };
        editor.send(json!({"id":1,"method":"initialize"}));
        assert_eq!(editor.reply(1)["result"]["capabilities"]["textDocumentSync"], 1);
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
        let _ = fs::remove_file(self.dir.path().join("block"));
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

// Hold one real snapshot discovery open, avoiding races against fast compilers.
#[cfg(unix)]
fn blocked() -> Editor {
    use std::{env, os::unix::fs::PermissionsExt};
    let mut editor = Editor::start(|root, cmd| {
        let shim = root.join("git");
        fs::write(
            &shim,
            r#"#!/bin/sh
if test -f block; then
    touch started
    while test -f block; do sleep 0.02; done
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
    });
    editor.open();
    fs::write(editor.dir.path().join("block"), "").unwrap();
    editor.diagnostics("2");
    for _ in 0..400 {
        if editor.dir.path().join("started").exists() {
            return editor;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("worker did not start");
}

#[cfg(unix)]
#[test]
fn cancel_active_and_queued_requests_while_git_is_blocked() {
    let mut editor = blocked();
    editor.diagnostics(2);
    for id in [json!(2), json!("2")] {
        editor.send(json!({"method":"$/cancelRequest","params":{"id":id}}));
        assert_eq!(editor.reply(id)["error"]["code"], -32800);
    }
    editor.send(json!({"method":"$/cancelRequest","params":{"id":"2"}}));
    editor.diagnostics("2");
    fs::remove_file(editor.dir.path().join("block")).unwrap();
    assert_eq!(editor.reply("2")["result"]["items"][0]["code"], "binding");
    editor.stop();
}

#[cfg(unix)]
#[test]
fn changing_text_withdraws_stale_results_and_keeps_the_latest_version() {
    let mut editor = blocked();
    editor.diagnostics(3);
    editor.edit(3);
    assert_eq!(editor.reply("2")["error"]["code"], -32801);
    assert_eq!(editor.reply(3)["error"]["code"], -32801);
    editor.edit(2);
    editor.diagnostics(4);
    fs::remove_file(editor.dir.path().join("block")).unwrap();
    assert_eq!(editor.reply(4)["result"]["items"], json!([]));
    editor.stop();
}
