//! The multi-project Workbench lists without writing and owns lazily.
use super::*;
use crate::local::workbench::{LocalProject, Owners, Reached};

pub(super) fn embedded() -> Embedded {
    Embedded {
        launch: |_| Err(invalid("no runs in this test")),
        build: tl_node::build,
        actor: |_, _, _, _| Box::pin(async { Err(invalid("no actors in this test")) }),
        node: |root| {
            let resources = tl_node::local_capacity(root)?;
            Ok((
                (resources, tl_node::usage, tl_node::external_version),
                Arc::new(tl_node::query_worker(64 << 20, 1)?),
                tl_node::upload,
            ))
        },
        gateways: |_, _, _, _, _| Box::pin(async { Err(tl_core::invalid("no gateways in this test")) }),
    }
}

/// No owner answers here: a store locked by another process stays
/// unreachable. The `tl` host tests attach to real owners.
pub(super) fn refuse(
    _: std::path::PathBuf,
    _: std::path::PathBuf,
    _: String,
    _: tl_api::Visitors,
) -> crate::local::AttachFuture {
    Box::pin(async { Err(invalid("no attachable owner in this test")) })
}

fn tree(dir: &Path) -> Vec<(std::path::PathBuf, u64)> {
    let mut all = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                pending.push(entry.path());
            }
            all.push((entry.path(), if meta.is_dir() { 0 } else { meta.len() }));
        }
    }
    all.sort();
    all
}

#[tokio::test]
async fn listing_never_writes_and_owners_open_once_on_demand() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let project = |name: &str| {
        let root = dir.path().join(name);
        fs::create_dir_all(&root).unwrap();
        LocalProject { name: name.into(), store: Some(root.join(".tensorlane")), root, branch: "main".into() }
    };
    let (ready, busy, empty) = (project("ready"), project("busy"), project("empty"));
    for store in [&ready.store, &busy.store] {
        let store = store.as_ref().unwrap();
        fs::create_dir(store).unwrap();
        fs::set_permissions(store, fs::Permissions::from_mode(0o700)).unwrap();
        drop(open(store, false).await?);
    }
    // Another `tl` process owns `busy`: it holds the lock and its socket.
    let busy_store = busy.store.clone().unwrap();
    let held = bind(&busy_store, acquire(&busy_store)?.unwrap())?;
    let hosted =
        LocalProject { name: "hosted".into(), store: None, root: dir.path().into(), branch: "main".into() };
    let (stop, stopped) = watch::channel(());
    let owners =
        Owners::new(vec![ready, busy, empty, hosted], embedded(), refuse, None, Default::default(), stopped)?;

    let before = tree(dir.path());
    let states = |listed: Vec<serde_json::Value>| -> Vec<String> {
        listed.iter().map(|p| p["state"].as_str().unwrap().to_owned()).collect()
    };
    // Another process's live owner does not block: opening attaches to it.
    assert_eq!(
        states(owners.list(&[], &session::ui::Reach::All).await),
        ["ready", "ready", "empty", "hosted"]
    );
    assert_eq!(tree(dir.path()), before, "listing must not touch any store");

    // Refusals leave every store as it was, and are retried, not cached.
    for name in ["busy", "empty", "hosted"] {
        assert!(owners.open(owners.find(name).unwrap()).await.is_err(), "{name}");
        assert!(owners.reach(owners.find(name).unwrap()).await.is_err(), "{name}");
    }
    assert!(!dir.path().join("empty/.tensorlane").exists());
    assert_eq!(tree(dir.path()), before);

    let first = owners.open(owners.find("ready").unwrap()).await?;
    let again = owners.open(owners.find("ready").unwrap()).await?;
    assert!(std::ptr::eq(first.project(), again.project()), "one owner per store");
    assert!(dir.path().join("ready/.tensorlane/host.sock").exists(), "tl commands reach this owner");
    let listed = owners.list(&[], &session::ui::Reach::All).await;
    assert_eq!(listed[0]["state"], "open");
    assert_eq!(listed[0]["overview"]["head"], serde_json::Value::Null);

    drop(held);
    // Once the other owner is gone, the next request becomes the owner.
    let reached = owners.reach(owners.find("busy").unwrap()).await?;
    assert!(matches!(reached, Reached::Owned(_)), "a released store opens on retry");
    assert!(owners.open(owners.find("busy").unwrap()).await.is_ok());

    // Shutdown waits for requests in flight, as the Workbench's own do.
    drop((first, again, reached, stop));
    owners.close().await?;
    assert!(!dir.path().join("ready/.tensorlane/host.sock").exists());
    assert!(acquire(&dir.path().join("ready/.tensorlane"))?.is_some(), "shutdown releases ownership");
    Ok(())
}
