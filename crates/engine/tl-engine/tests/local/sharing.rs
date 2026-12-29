//! Shares, their withdrawal, and collection.
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use tl_core::Error;
use tl_engine::{Engine, ShareRequest};
use tl_run::{Eviction, GcPolicy};
use tl_tables::{EditOp, Tables};
use tl_types::{GcMode, RunStatus};

use crate::rig::{self, OPS, Rig, caller, compile, compile_with, integers, target};

/// All files below a directory.
pub fn stored(dir: &Path) -> Vec<PathBuf> {
    let paths = std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path());
    paths.flat_map(|path| if path.is_dir() { stored(&path) } else { vec![path] }).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_shows_chosen_rows_until_it_is_withdrawn() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
    rig.run(&source).await;
    rig.append(&target(&source, "numbers"), 1..=6).await;
    let commit = rig.run(&source).await.commit.unwrap();
    let request = ShareRequest {
        share_id: "partner".into(),
        reference: commit,
        table: "a.tlane:a".into(),
        columns: vec!["value".into()],
        filter_sql: Some("value > 6".into()),
    };
    let share = rig.engine.share(&caller(), request.clone()).await.unwrap();
    assert_eq!((share.share_id.as_str(), share.filter_sql.as_deref()), ("partner", Some("value > 6")));
    let files = rig.dir.path().join("store/shared/partner");
    assert!(!stored(&files).is_empty());

    let policy = GcPolicy { eviction: Eviction::Ttl { seconds: 0 }, ..GcPolicy::default() };
    assert!(rig.engine.revoke_share(&caller(), "partner").await.unwrap());
    assert!(!rig.engine.revoke_share(&caller(), "partner").await.unwrap());
    let again = rig.engine.share(&caller(), request).await.unwrap_err();
    assert!(matches!(again, Error::Definition(_)), "an ID is never used twice: {again:?}");

    let tester = caller();
    let collect = |mode, dry_run| rig.engine.gc(&tester, mode, dry_run, &policy);
    let fresh = collect(GcMode::Manual, false).await.unwrap();
    assert_eq!(fresh.deleted_objects, 0, "objects of the last hour may belong to a run in progress");
    let old = SystemTime::now() - Duration::from_secs(2 * 86_400);
    for path in stored(&rig.dir.path().join("store")) {
        std::fs::File::options().write(true).open(path).unwrap().set_modified(old).unwrap();
    }
    let planned = collect(GcMode::Manual, true).await.unwrap();
    assert!(planned.deleted_objects > 0 && !stored(&files).is_empty(), "a dry run deletes nothing");
    let done = collect(GcMode::Manual, false).await.unwrap();
    assert_eq!(planned.deleted_objects, done.deleted_objects);
    assert!(stored(&files).is_empty(), "nothing of a withdrawn share stays");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6, 8, 10, 12]);
    for mode in [GcMode::Compact, GcMode::Full, GcMode::Auto] {
        rig.engine.gc(&caller(), mode, false, &policy).await.unwrap();
        assert_eq!(rig.ints("SELECT sum(value) FROM \"a.tlane:a\"").await, [42]);
    }
    // What was proven stays proven for repacked data.
    assert_eq!(rig.run(&source).await.dispatched_units, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn results_of_replaced_code_are_left_over() {
    let rig = Rig::new();
    let source = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(a.value)\n";
    let first = compile(&rig.engine, source);
    rig.run(&first).await;
    rig.append(&target(&first, "numbers"), 1..=3).await;
    rig.run(&first).await;
    let (tester, policy) = (caller(), GcPolicy::default());
    let left = || async { rig.engine.leftovers(&tester, "main", &policy).await.unwrap() };
    assert_eq!(left().await, []);
    let kept = compile_with(&rig.engine, source, &OPS.replace("x * 2", "x + x"));
    rig.submit(&kept, Some("KEEP a.tlane:a")).await.unwrap();
    assert_eq!(left().await, [], "KEEP carries the result on");
    let changed = compile_with(&rig.engine, source, &OPS.replace("x + 1", "1 + x"));
    rig.submit(&changed, Some("KEEP a.tlane:a")).await.unwrap();
    let found = left().await;
    // One result over no rows, and one over three.
    assert!(!found.is_empty() && found.iter().any(|left| left.bytes > 0), "{found:?}");
    assert!(found.iter().all(|left| !left.protected && left.replaced_ms > 0), "{found:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_table_comes_back_when_somebody_needs_it() {
    let rig = Rig::new();
    let text = "external numbers: { x: int }\nlet a = double(numbers.x)\nlet b = inc(a.value)\n";
    let source = compile(&rig.engine, text);
    rig.append(&target(&source, "numbers"), [1, 2]).await;
    let full = rig.run(&source).await.commit.unwrap();
    let policy = GcPolicy::default();
    let by = &caller();
    let drop = |table: &'static str, dry| rig.engine.withdraw(by, "main", table, dry, &policy);
    let dry = drop("a.tlane:a", true).await.unwrap();
    assert!(dry.commit.is_none() && dry.candidate.bytes > 0);
    assert_eq!(rig.head().await, Some(full.clone()));
    assert!(drop("a.tlane:numbers", false).await.unwrap_err().to_string().contains("is a source"));
    assert!(matches!(drop("a.tlane:none", false).await, Err(Error::NotFound(_))));

    let done = drop("a.tlane:a", false).await.unwrap();
    assert_eq!((rig.head().await, done.candidate.bytes), (done.commit, dry.candidate.bytes));
    let gone = rig.try_sql("SELECT * FROM \"a.tlane:a\"").await.unwrap_err();
    assert!(gone.to_string().contains("withdrawn"), "{gone}");
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5]);
    let old = format!("SELECT value FROM \"a.tlane:a\" FOR VERSION AS OF '{full}' ORDER BY _pos");
    assert_eq!(rig.ints(&old).await, [2, 4]);
    assert!(matches!(drop("a.tlane:a", false).await, Err(Error::NotFound(_))));

    // It is still a result, before and after the next run that does without it.
    let row = rig::numbers([7]);
    for _ in 0..2 {
        let edit = [EditOp::Append(row.clone())];
        let refused = rig.engine.edit(by, "main", &integers(&target(&source, "a")), &edit).await.unwrap_err();
        assert!(refused.to_string().contains("is computed"), "{refused}");
        assert_eq!(rig.run(&source).await.dispatched_units, 0);
    }

    // The next run needs the rows for a new one, and then has all of them.
    rig.append(&target(&source, "numbers"), [3]).await;
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [2, 4, 6]);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:b\" ORDER BY _pos").await, [3, 5, 7]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_table_leaves_nothing_of_its_refresh() {
    let rig = Rig::new();
    let source = compile(&rig.engine, "external numbers: { x: int }\nlet a = double(numbers.x)\n");
    rig.append(&target(&source, "numbers"), [1, 2]).await;
    rig.run(&source).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a WHERE value = 4")).await.unwrap();
    let a = target(&source, "a").node;
    let state = async || {
        let tables = rig.engine.stores().tables();
        let commit = tables.read_commit(0, &rig.head().await.unwrap()).await.unwrap().unwrap();
        let meta = tables.commit_meta(&commit).await.unwrap().unwrap();
        let node = &meta.nodes[&a];
        (node.original.is_some(), node.result.proof.overrides, meta.computed.contains(&a))
    };
    assert_eq!(state().await, (true, true, true));
    rig.engine.withdraw(&caller(), "main", "a.tlane:a", false, &GcPolicy::default()).await.unwrap();
    assert_eq!(state().await, (false, false, true));
    rig.append(&target(&source, "numbers"), [3]).await;
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:a\" ORDER BY _pos").await, [10, 20, 30]);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_output_of_a_loop_can_be_withdrawn() {
    let rig = Rig::new();
    let text = "let start = [5]
let out = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return (current, state)
}
";
    let source = compile(&rig.engine, text);
    assert_eq!(rig.run(&source).await.status, RunStatus::Succeeded);
    let name = "a.tlane:out.current";
    let done = rig.engine.withdraw(&caller(), "main", name, false, &GcPolicy::default()).await.unwrap();
    let port = done.candidate.port;
    let tables = rig.engine.stores().tables();
    let commit = tables.read_commit(0, &done.commit.unwrap()).await.unwrap().unwrap();
    let meta = tables.commit_meta(&commit).await.unwrap().unwrap();
    let node = &meta.nodes[&source.names.target(name).unwrap().next().unwrap().node];
    let results = std::iter::once(&node.result).chain(node.original.as_deref());
    for left in results {
        assert!(!left.tables.contains_key(&port) && !left.counts.contains_key(&port));
        assert!(!left.proof.available.contains(&port) && left.proof.ports.contains_key(&port));
    }
    assert_eq!(rig.ints("SELECT value FROM \"a.tlane:out.state\" ORDER BY _pos").await, [5, 70]);
}
