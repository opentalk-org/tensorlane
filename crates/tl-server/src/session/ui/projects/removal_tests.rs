//! `Remove` at a window, over HTTP: origin, method and body are checked
//! before any work; a preview never changes the store; a removal needs the
//! typed name and the previewed token.
use super::super::deps::tests::{embedded, record, refuse, send};
use super::serve_on;
use crate::local::workbench::{LocalProject, Owners};
use std::os::unix::fs::PermissionsExt;
use tl_core::Result;
use tokio::net::TcpListener;

#[tokio::test]
async fn removal_checks_origin_and_body_previews_then_removes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let listed = |name: &str| {
        let root = dir.path().join(name);
        std::fs::create_dir(&root).unwrap();
        LocalProject { name: name.into(), store: Some(root.join(".tensorlane")), root, branch: "main".into() }
    };
    let (demo, empty) = (listed("demo"), listed("empty"));
    let store = demo.store.clone().unwrap();
    std::fs::create_dir(&store).unwrap();
    std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o700)).unwrap();
    let lock = crate::local::acquire(&store)?.unwrap();
    drop(crate::local::open_at(&store, false, demo.root.clone(), None).await?);
    drop(lock);
    let (_stop, stopped) = tokio::sync::watch::channel(());
    let owners = Owners::new(vec![demo, empty], embedded(), refuse, None, Default::default(), stopped)?;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    let origin = format!("https://{host}");
    let server = serve_on(&owners, listener);
    let (route, empty) = ("/v1/demo/Remove", "/v1/empty/Remove");
    let client = async {
        let body = "{}";
        assert_eq!(send(&host, "POST", route, Some("null"), body).await.0, 403, "opaque origin");
        assert_eq!(
            send(&host, "POST", route, Some("http://other.invalid"), body).await.0,
            403,
            "cross-origin"
        );
        assert_eq!(send(&host, "POST", route, Some(&origin), "not json").await.0, 400);
        assert_eq!(send(&host, "POST", "/v1/absent/Remove", Some(&origin), body).await.0, 404);
        let half = r#"{"confirm":"demo"}"#;
        assert_eq!(send(&host, "POST", route, Some(&origin), half).await.0, 400, "confirm needs a token");
        let (status, answer) = send(&host, "POST", empty, Some(&origin), body).await;
        assert_eq!((status, record(&answer)), (200, serde_json::json!({"Removal": null})));
        assert!(!dir.path().join("empty/.tensorlane").exists(), "a preview never creates a store");
        let (status, answer) = send(&host, "POST", route, None, body).await;
        assert_eq!(status, 200, "{answer}");
        let preview = record(&answer);
        let shown = &preview["Removal"];
        assert_eq!((shown["project"].as_str(), shown["runs"].as_u64()), (Some("demo"), Some(0)), "{preview}");
        let previewed = shown["token"].as_str().unwrap();
        let removal =
            |confirm: &str, token: &str| serde_json::json!({"confirm":confirm,"token":token}).to_string();
        let (status, answer) = send(&host, "POST", route, Some(&origin), &removal("Demo", previewed)).await;
        assert_eq!((status, answer.contains("type demo to confirm")), (400, true), "{answer}");
        let (status, answer) = send(&host, "POST", route, Some(&origin), &removal("demo", "stale")).await;
        assert_eq!((status, answer.contains("changed since the preview")), (400, true), "{answer}");
        assert!(store.join("catalog").is_dir(), "refusals keep the store");
        let (status, answer) = send(&host, "POST", route, Some(&origin), &removal("demo", previewed)).await;
        assert_eq!(status, 200, "{answer}");
        assert!(!store.join("catalog").exists());
    };
    tokio::select! {
        served = server => panic!("the server stopped: {served:?}"),
        () = client => {}
    }
    Ok(())
}
