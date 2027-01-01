//! A `tl` that somebody copied elsewhere has the Workbench inside.
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::desk::{Desk, SQL, finish};
use crate::soon;

/// `tl` in the directory of the desk, so that there is no checkout above it.
fn moved(desk: &Desk) -> PathBuf {
    let (binary, moved) = (Path::new(env!("CARGO_BIN_EXE_tl")), desk.folder().join("tl"));
    // Another file system has no link to it.
    if std::fs::hard_link(binary, &moved).is_err() {
        std::fs::copy(binary, &moved).unwrap();
    }
    moved
}

fn command(desk: &Desk, binary: &Path, line: &str) -> Command {
    let usual = desk.command(line);
    let mut command = Command::new(binary);
    command.args(usual.get_args()).current_dir(desk.root()).env_clear();
    command.envs(usual.get_envs().filter_map(|(name, value)| Some((name, value?))));
    // As good as not set.
    command.env("TL_UI", "");
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

#[tokio::test(flavor = "multi_thread")]
async fn a_binary_without_a_checkout_serves_the_embedded_workbench() {
    let desk = Desk::new();
    desk.write("q.tlane", SQL);
    desk.commit();
    let binary = moved(&desk);
    let config = desk.folder().join("server.toml");
    std::fs::write(&config, crate::server::CONFIG).unwrap();
    let mut server = command(&desk, &binary, "--json server --config");
    server.arg(config);
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(3).unwrap();
    for started in [command(&desk, &binary, "--json ui --port 0"), server] {
        let service = desk.serve(started);
        let url = service.said["url"].as_str().unwrap().trim_end_matches('/').to_owned();
        for (path, source) in [
            ("/", "ui/workbench/index.html"),
            ("/workbench/main.js", "ui/workbench/main.js"),
            ("/workbench/sdk/index.js", "sdks/js/index.js"),
            ("/workbench/views/custom/frame.html", "ui/workbench/views/custom/frame.html"),
            ("/session.js", "ui/session.js"),
            ("/highlights.scm", "editors/tree-sitter-tlane/queries/highlights.scm"),
            ("/assets/tlane.wasm", "ui/assets/tlane.wasm"),
        ] {
            let answer = soon("the answer", reqwest::get(format!("{url}{path}"))).await.unwrap();
            assert_eq!(answer.status(), 200, "{path}");
            // The tag of a file on disk has its inode, size and time instead of a digest.
            assert_eq!(answer.headers()["etag"].len(), 34, "{path} comes from a disk");
            let body = soon("the answer", answer.bytes()).await.unwrap();
            assert!(body == std::fs::read(repository.join(source)).unwrap(), "{path}");
        }
        assert_eq!(service.stop(), Some(0));
    }
}

#[test]
fn a_wrong_directory_for_the_workbench_is_an_error() {
    let desk = Desk::new();
    let config = desk.folder().join("server.toml");
    std::fs::write(&config, crate::server::CONFIG).unwrap();
    let mut server = desk.command("server --config");
    server.arg(config);
    for mut command in [desk.command("ui --port 0"), server] {
        command.env("TL_UI", desk.root());
        assert!(finish(command, "").failed().contains("TL_UI is not a directory with the Workbench"));
    }
}
