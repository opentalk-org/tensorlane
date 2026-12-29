//! The static files of the Workbench.
use std::fs;
use std::os::unix::fs::symlink;

use crate::host::{Host, Options};

#[tokio::test(flavor = "multi_thread")]
async fn only_files_of_the_workbench_are_served() {
    let dir = tempfile::tempdir().unwrap();
    let (ui, root) = (dir.path().join("ui"), dir.path().join("ui/dist"));
    fs::create_dir_all(root.join("part")).unwrap();
    fs::create_dir_all(dir.path().join("outside")).unwrap();
    for (file, text) in [
        ("ui/dist/index.html", "<p>hello"),
        ("ui/dist/part/app.js", "let app"),
        ("ui/dist/.env.js", "PRIVATE"),
        ("ui/dist/part/python.scm", "(comment)"),
        ("ui/dist/notes.txt", "PRIVATE"),
        ("ui/private.js", "PRIVATE"),
        ("outside/private.js", "PRIVATE"),
    ] {
        fs::write(dir.path().join(file), text).unwrap();
    }
    symlink(dir.path().join("outside/private.js"), root.join("link.js")).unwrap();
    symlink(dir.path().join("outside"), root.join("linked")).unwrap();
    symlink("part/app.js", root.join("inner.js")).unwrap();
    let host = Host::with(Options { assets: Some(ui), ..Options::default() }).await;
    for (path, text, kind) in [
        ("/", "<p>hello", "text/html"),
        ("/part/app.js", "let app", "text/javascript"),
        ("/part/python.scm", "(comment)", "text/plain"),
    ] {
        let (status, answer) = host.raw("GET", path, None).await;
        assert!(status == 200 && answer.ends_with(text) && answer.contains(kind), "{answer}");
        assert!(answer.contains("content-security-policy"));
    }
    let get = reqwest::Client::new().get(format!("{}/part/app.js", host.address));
    let answer = get.try_clone().unwrap().send().await.unwrap();
    assert_eq!(answer.headers()["cache-control"], "no-cache");
    let again = get.header("if-none-match", &answer.headers()["etag"]).send().await.unwrap();
    assert_eq!(again.status().as_u16(), 304);
    fs::write(root.join("part/app.js"), "let changed").unwrap();
    assert!(host.raw("GET", "/part/app.js", None).await.1.ends_with("let changed"));
    let outside = dir.path().join("outside/private.js");
    let absolute = format!("/{}", outside.display());
    for path in [
        "/../private.js",
        "/part/../../private.js",
        "/%2e%2e/private.js",
        "/..%2fprivate.js",
        "/part/..%2f..%2fprivate.js",
        "/..%5cprivate.js",
        "/%252e%252e/private.js",
        "/link.js",
        "/linked/private.js",
        "/inner.js",
        "/.env.js",
        "/notes.txt",
        "/part",
        "/part/",
        "//part/app.js",
        "/part//app.js",
        "/part/app.js%00",
        "/missing.js",
        &absolute,
    ] {
        let (status, answer) = host.raw("GET", path, None).await;
        assert!(status == 404 && !answer.contains("PRIVATE"), "{path}: {answer}");
        assert!(!answer.contains(dir.path().to_str().unwrap()), "{path}: {answer}");
    }
    assert_eq!(host.raw("POST", "/index.html", None).await.0, 405);
    let (status, mode) = host.raw("GET", "/mode.json", None).await;
    assert!(status == 200 && !mode.contains("demo"), "strangers do not learn which projects there are");
    assert_eq!(host.raw("GET", "/health", None).await.0, 200);
    assert_eq!(host.raw("GET", "/version", None).await.0, 200);
}
