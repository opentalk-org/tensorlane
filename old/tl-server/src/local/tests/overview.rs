//! The projects overview reads catalogs by peeking: run states, a cache that
//! reuses unchanged heads, and no store created or touched by a listing.
use super::*;
use crate::local::overview::{Overview, Probe};
use serde_json::{Value, json};
use std::sync::atomic::Ordering;
use tl_run::GitRun;

fn git(run: &str) -> GitRun {
    GitRun {
        run_id: run.into(),
        git_sha: tl_core::digest("overview", [run])[..40].into(),
        ..Default::default()
    }
}

/// Published phases (ok, failed) are covered by tl-store's peek test; a
/// publication needs graph fixtures this crate does not depend on.
#[tokio::test]
async fn overview_rows_report_run_states_and_reuse_an_unchanged_catalog() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join(".tensorlane");
    let (objects, _) = Local::open(root.join("objects"), 4, 128 << 20)?;
    let store = Store::create(root.join("catalog"), objects)?;
    let overview = Overview::default();
    let probe = |live| Probe { name: "p".into(), store: root.clone(), branch: "main".into(), live };
    let row = |live| overview.rows(&[probe(live)]).remove(0);
    let peeks = || overview.peeks.load(Ordering::Relaxed);
    let admit = |id: &str| -> Result<()> {
        let head = store.head("main")?;
        store.begin_run(&head, &git(id), head.expected.clone(), None)
    };

    let empty = row(true);
    assert_eq!((&empty["run"], &empty["head"]), (&Value::Null, &Value::Null));
    admit("first")?;
    let running = row(true);
    assert_eq!(running["run"]["id"], "first");
    assert_eq!(running["run"]["state"], "running");
    // An admitted run without a live owner can no longer finish.
    assert_eq!(row(false)["run"]["state"], "interrupted");

    // An unchanged catalog answers from the cache without opening SQLite.
    let before = peeks();
    assert_eq!(row(true), running);
    assert_eq!(peeks(), before);

    // A new admission changes the catalog: exactly one more peek.
    admit("second")?;
    assert_eq!(row(true)["run"]["id"], "second");
    assert_eq!(peeks(), before + 1);
    assert_eq!(row(true)["run"]["id"], "second");
    assert_eq!(peeks(), before + 1);
    Ok(())
}

#[tokio::test]
async fn listing_an_unopened_project_creates_no_store() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("fresh/.tensorlane");
    let overview = Overview::default();
    let probe = Probe { name: "fresh".into(), store: missing.clone(), branch: "main".into(), live: false };
    assert_eq!(overview.rows(&[probe]), [json!({})]);
    assert!(!missing.exists(), "a listing never creates a store");
    Ok(())
}
