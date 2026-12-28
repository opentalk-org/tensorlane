//! One Git repository, several projects: the editor resolves each file's
//! own project, and `tl check` reports what a project cannot contain.
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    process::{Command, Output, Stdio},
};

fn tl(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_tl")).args(args).current_dir(dir).output().unwrap()
}

fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn monorepo() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    assert!(Command::new("git").args(["init", "-q"]).current_dir(dir.path()).status().unwrap().success());
    write(dir.path(), "services/a/tl.toml", "");
    write(dir.path(), "services/a/shared.tlane", "let base = [1]\n");
    write(dir.path(), "services/a/main.tlane", "import \"shared.tlane\" as shared\nlet a = shared.base\n");
    write(dir.path(), "services/b/tl.toml", "");
    write(dir.path(), "services/b/main.tlane", "import \"shared.tlane\" as shared\nlet b = shared.base\n");
    dir
}

#[test]
fn the_editor_keeps_one_project_per_manifest() {
    let dir = monorepo();
    let root = dir.path().canonicalize().unwrap();
    // Started at the Git top level, as an editor opening the repository does.
    let mut child = Command::new(env!("CARGO_BIN_EXE_tl"))
        .arg("lsp")
        .current_dir(&root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut send = |message: Value| {
        let body = message.to_string();
        write!(input, "Content-Length: {}\r\n\r\n{body}", body.len()).unwrap();
    };
    let mut reply = |id: i64| -> Value {
        let mut header = String::new();
        output.read_line(&mut header).unwrap();
        let size: usize = header.trim().strip_prefix("Content-Length: ").unwrap().parse().unwrap();
        output.read_line(&mut String::new()).unwrap();
        let mut body = vec![0; size];
        output.read_exact(&mut body).unwrap();
        let message: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(message["id"], id, "{message}");
        message
    };
    let uri = |path: &str| format!("file://{}", root.join(path).display());
    let diagnose = |id: i64, path: &str| json!({"id":id,"method":"textDocument/diagnostic","params":{"textDocument":{"uri":uri(path)}}});
    send(json!({"id":1,"method":"initialize","params":{}}));
    reply(1);
    // `shared.tlane` exists in project a only: the same import resolves
    // there and is missing in project b.
    send(diagnose(2, "services/a/main.tlane"));
    assert_eq!(reply(2)["result"]["items"], json!([]));
    send(diagnose(3, "services/b/main.tlane"));
    let missing = reply(3);
    assert!(!missing["result"]["items"].as_array().unwrap().is_empty(), "{missing}");
    // An unsaved buffer belongs to its own project.
    let text = "let base = [2]\n";
    send(json!({"method":"textDocument/didOpen","params":{"textDocument":{
        "uri":uri("services/b/shared.tlane"),"version":1,"text":text}}}));
    send(diagnose(4, "services/a/main.tlane"));
    assert_eq!(reply(4)["result"]["items"], json!([]));
    // A file outside every project falls to the repository itself.
    write(&root, "loose.tlane", "let loose = [1]\n");
    send(diagnose(5, "loose.tlane"));
    assert_eq!(reply(5)["result"]["items"], json!([]));
    send(json!({"id":9,"method":"shutdown"}));
    reply(9);
    send(json!({"method":"exit"}));
    assert!(child.wait().unwrap().success());
}

#[test]
fn check_reports_nested_projects_and_inherited_workspaces() {
    let dir = monorepo();
    let a = dir.path().join("services/a");
    assert!(tl(&a, &["check"]).status.success());
    assert!(tl(&dir.path().join("services/b"), &["check"]).status.code() == Some(1));

    write(&a, "tools/inner/tl.toml", "");
    let nested = tl(&a, &["check"]);
    let error = String::from_utf8_lossy(&nested.stderr).into_owned();
    assert!(!nested.status.success() && error.contains("nested project"), "{error}");
    assert!(error.contains("tl.toml") && error.contains("tools/inner/tl.toml"), "{error}");
    // The inner directory is a project of its own all the same.
    assert!(tl(&a.join("tools/inner"), &["check"]).status.success());
    fs::remove_dir_all(a.join("tools")).unwrap();

    // `tl init` above existing projects names both manifests.
    let above = tl(dir.path(), &["init", "services"]);
    let error = String::from_utf8_lossy(&above.stderr).into_owned();
    assert!(!above.status.success(), "{above:?}");
    assert!(error.contains("services/tl.toml") && error.contains("services/a/tl.toml"), "{error}");
    assert!(!dir.path().join("services/tl.toml").exists());
    // In a directory of its own it creates the project there.
    fs::create_dir_all(dir.path().join("services/c")).unwrap();
    assert!(tl(dir.path(), &["init", "services/c"]).status.success());
    assert!(dir.path().join("services/c/tl.toml").is_file() && !dir.path().join("tl.toml").exists());

    write(&a, "ops/Cargo.toml", "[package]\nname = \"ops\"\nversion.workspace = true\nedition = \"2024\"\n");
    let inherited = tl(&a, &["check"]);
    let error = String::from_utf8_lossy(&inherited.stderr).into_owned();
    assert!(!inherited.status.success() && error.contains("ops/Cargo.toml"), "{error}");
    assert!(error.contains("workspace above the project root") && error.contains("{ path ="), "{error}");
}
