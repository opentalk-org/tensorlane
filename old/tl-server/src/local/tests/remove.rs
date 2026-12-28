//! `tl store rm` and the Workbench's "Remove data": the store goes, Git and
//! sources stay, an interrupted removal resumes, consumers and busy owners
//! refuse.
use super::*;
use crate::local::{
    remove::{self, preview, preview_checkout},
    workbench::{LocalProject, Owners},
};
use std::path::PathBuf;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=test", "-c", "user.email=test@example.invalid"])
        .args(args)
        .output()
        .unwrap();
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap()
}

/// A committed checkout with an uncommitted source edit and a local store.
async fn project(parent: &Path, name: &str, files: &[(&str, &str)]) -> Result<(PathBuf, PathBuf)> {
    let root = parent.join(name);
    fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    fs::write(root.join(".gitignore"), ".tensorlane/\n").unwrap();
    fs::write(root.join("tl.toml"), "").unwrap();
    for (file, text) in files {
        fs::write(root.join(file), text).unwrap();
    }
    fs::write(root.join("leaf.py"), "def f(x: int) -> int:\n    return x\n").unwrap();
    git(&root, &["add", "-A"]);
    git(&root, &["commit", "-qm", "initial"]);
    fs::write(root.join("leaf.py"), "def f(x: int) -> int:\n    return x + 1\n").unwrap();
    let store = root.join(".tensorlane");
    fs::create_dir(&store).unwrap();
    fs::set_permissions(&store, fs::Permissions::from_mode(0o700)).unwrap();
    let lock = locked(&store);
    drop(open_at(&store, false, root.clone(), None).await?);
    drop(lock);
    Ok((root, store))
}

/// Take `host.lock`. A `git` child of a parallel test can hold a copy of
/// a just-released lock between its fork and exec, so retry briefly.
fn locked(store: &Path) -> File {
    for _ in 0..200 {
        if let Some(lock) = acquire(store).unwrap() {
            return lock;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("host.lock stays held")
}

/// Everything Git knows: refs, HEAD, index and working tree status.
fn git_state(root: &Path) -> String {
    ["for-each-ref", "rev-parse HEAD", "status --porcelain --ignored", "ls-files -s"]
        .iter()
        .map(|args| git(root, &args.split(' ').collect::<Vec<_>>()))
        .collect()
}

fn entries(store: &Path) -> Vec<String> {
    let mut names: Vec<_> =
        fs::read_dir(store).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    names
}

#[tokio::test]
async fn removing_an_idle_project_keeps_git_and_sources_and_starts_afresh() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (root, store) = project(dir.path(), "demo", &[("tl.toml", "[project]\nbranch = \"main\"\n")]).await?;
    fs::write(store.join("objects/".to_owned() + &"a".repeat(64)), b"payload").unwrap();
    let (git_before, source) = (git_state(&root), fs::read(root.join("leaf.py")).unwrap());
    let shown = preview(&store, "demo", Vec::new())?.expect("a store");
    assert!(!shown.live && shown.active_count == 0);
    assert_eq!((shown.runs, shown.commits), (0, 0));
    assert!(shown.bytes >= 7 && shown.files >= 2, "{shown:?}");
    remove::remove(&store, &shown)?;
    assert_eq!(entries(&store), [".gitignore", "host.lock"]);
    assert!(preview(&store, "demo", Vec::new())?.is_none(), "no store yet");
    assert_eq!(git_state(&root), git_before);
    assert_eq!(fs::read(root.join("leaf.py")).unwrap(), source);
    // The next owner creates a new store with a new identity.
    let lock = locked(&store);
    let (fresh, _) = open_at(&store, false, root, None).await?;
    assert_ne!(fresh.store().0, shown.store_id);
    drop((fresh, lock));
    Ok(())
}

#[tokio::test]
async fn a_live_owner_or_a_changed_store_refuses() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (_, store) = project(dir.path(), "demo", &[]).await?;
    let shown = preview(&store, "demo", Vec::new())?.unwrap();
    let held = locked(&store);
    assert!(preview(&store, "demo", Vec::new())?.unwrap().live);
    drop(held);
    // A preview of another store (or an older state) never confirms this one.
    let stale = tl_api::RemovalPreview { token: "older".into(), ..shown.clone() };
    let error = remove::remove(&store, &stale).unwrap_err().to_string();
    assert!(error.contains("changed since the preview"), "{error}");
    assert!(store.join("catalog").is_dir());
    // Active runs are named.
    let busy = tl_api::RemovalPreview { active_runs: vec!["r1".into()], active_count: 3, ..shown };
    let error = busy.check_idle().unwrap_err().to_string();
    assert!(error.contains("3 active runs: r1 and 2 more"), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_crash_after_the_retired_marker_resumes_and_never_reads_half_a_store() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (root, store) = project(dir.path(), "demo", &[]).await?;
    for renamed in [false, true] {
        // Crash right after the marker, or after the catalog moved aside.
        fs::write(store.join("retired"), b"crashed").unwrap();
        if renamed {
            fs::rename(store.join("catalog"), store.join("catalog.retired")).unwrap();
        }
        assert!(preview(&store, "demo", Vec::new())?.is_none(), "a retired store is no store");
        let lock = locked(&store);
        assert_eq!(entries(&store), [".gitignore", "host.lock"], "taking the lock finishes it");
        drop(open_at(&store, false, root.clone(), None).await?);
        drop(lock);
    }
    Ok(())
}

#[tokio::test]
async fn consumers_refuse_unless_forced_and_the_workbench_removes() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (up, up_store) = project(dir.path(), "up", &[]).await?;
    let url = "https://github.com/example/up";
    git(&up, &["remote", "add", "origin", url]);
    let pin = format!("[deps.audio]\ngit = '{url}'\nrev = 'main'\n");
    let lock = format!("{pin}sha = '{}'\n", git(&up, &["rev-parse", "HEAD"]).trim());
    let (down, _) = project(dir.path(), "down", &[("tl.toml", &pin), ("tl.lock", &lock)]).await?;
    let scan = vec![("up".to_owned(), up.clone()), ("down".to_owned(), down.clone())];
    let shown = preview_checkout(&up_store, &up, "up", scan)?.unwrap();
    assert_eq!(shown.consumers.len(), 1, "{shown:?}");
    let error = shown.check_consumers(false).unwrap_err().to_string();
    assert!(error.contains("down (@audio, pin)"), "{error}");
    shown.check_consumers(true)?;

    // The Workbench: preview, refuse a wrong name or token, then remove an
    // owner it holds after that owner steps down.
    let listed = |name: &str, root: &Path| LocalProject {
        name: name.into(),
        store: Some(root.join(".tensorlane")),
        root: root.into(),
        branch: "main".into(),
    };
    let (stop, stopped) = watch::channel(());
    let owners = Owners::new(
        vec![listed("up", &up), listed("down", &down)],
        super::workbench::embedded(),
        super::workbench::refuse,
        None,
        Default::default(),
        stopped,
    )?;
    let index = owners.find("up").unwrap();
    drop(owners.open(index).await?);
    let shown = owners.removal_preview(index).await?.unwrap();
    assert!(shown.live && shown.consumers.len() == 1);
    let error = owners.remove(index, "down", &shown.token, true).await.err().unwrap().to_string();
    assert!(error.contains("type up to confirm"), "{error}");
    let error = owners.remove(index, "up", &shown.token, false).await.err().unwrap().to_string();
    assert!(error.contains("used by other local projects"), "{error}");
    assert!(owners.remove(index, "up", "older", true).await.is_err());
    owners.remove(index, "up", &shown.token, true).await?;
    assert_eq!(entries(&up_store), [".gitignore", "host.lock"]);
    let states: Vec<_> = owners
        .list(&[], &session::ui::Reach::All)
        .await
        .iter()
        .map(|p| p["state"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(states, ["empty", "ready"]);
    assert!(owners.open(index).await.is_err(), "the Workbench never creates a store");
    drop(stop);
    owners.close().await
}
