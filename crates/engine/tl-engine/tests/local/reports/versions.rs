//! Histories, pins, and what versions take, lack and change.
use std::sync::Arc;

use tl_api::Change;
use tl_core::Error;
use tl_engine::{Engine, StoredTable};
use tl_run::{Caller, GcPolicy, Scope};
use tl_tables::Tables;
use tl_types::{GcMode, RunStatus};

use super::{SOURCE, filled};
use crate::rig::{OPS, Rig, caller, compile, compile_with, target};

#[tokio::test(flavor = "multi_thread")]
async fn a_history_says_what_its_runs_did() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    rig.run(&source).await;
    let newest = rig.engine.log(&caller(), "main", 1).await.unwrap().remove(0);
    assert_eq!((newest.completed_rows, newest.leases, newest.keeps.len()), (4, 2, 0));
    let changed = compile_with(&rig.engine, SOURCE, &OPS.replace("x * 2", "x + x"));
    let kept = rig.submit(&changed, Some("KEEP a.tlane:a")).await.unwrap();
    assert_eq!(kept.status, RunStatus::Succeeded);
    let newest = rig.engine.log(&caller(), "main", 1).await.unwrap().remove(0);
    let (old, new) = (target(&source, "a").node, target(&changed, "a").node);
    let hash = |source: &tl_graph::Compilation, node| source.graph.nodes[node].op_hash.clone();
    assert_eq!(newest.keeps.get(&hash(&changed, &new)), Some(&hash(&source, &old)));
    assert!(matches!(rig.engine.log(&caller(), "unknown", 1).await, Err(Error::NotFound(_))));

    // Edits keep the ID of the run before them, but not its work.
    rig.append(&target(&changed, "numbers"), [3]).await;
    rig.engine.withdraw(&caller(), "main", "a.tlane:b", false, &GcPolicy::default()).await.unwrap();
    let log = rig.engine.log(&caller(), "main", 5).await.unwrap();
    assert_eq!(
        log.iter().map(|entry| (entry.completed_rows, entry.leases)).take(2).collect::<Vec<_>>(),
        [(0, 0); 2]
    );
    // The run that kept everything had no work either, and the one before the first edit had some.
    let worked: Vec<_> = log.iter().map(|entry| entry.leases).collect();
    assert_eq!(worked, [0, 0, 0, 2, 0]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_remembers_what_it_names() {
    let rig = Rig::new();
    let source = filled(&rig, [1]).await;
    rig.run(&source).await;
    let (_, pin) = rig.engine.pin(&caller(), "main", Some("a.tlane:a.value")).await.unwrap();
    assert_eq!((pin.canonical_path.as_deref(), pin.column), (Some("a.tlane:a.value"), Some(0)));
    let (id, table) = rig.engine.pin(&caller(), "main", Some("a.tlane:a")).await.unwrap();
    assert_eq!((table.canonical_path.as_deref(), table.column), (Some("a.tlane:a"), None));
    let pins = rig.engine.pins(&caller()).await.unwrap();
    assert!(pins.contains(&(id, table)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pin_names_the_table_that_stores_the_rows() {
    let rig = Rig::new();
    let source = compile(
        &rig.engine,
        "let raw = [{ x: 1 }, { x: 2 }]\nlet also = raw\nlet more = raw extend { extra = double(raw.x) }\n",
    );
    rig.run(&source).await;
    let pin = async |by: &Caller, name: &str| {
        let pin = rig.engine.pin(by, "main", Some(&format!("a.tlane:{name}"))).await.unwrap().1;
        (pin.canonical_path.unwrap(), pin.column)
    };
    let everyone = caller();
    assert_eq!(pin(&everyone, "more.x").await, pin(&everyone, "raw.x").await);
    assert_eq!(pin(&everyone, "also").await, pin(&everyone, "raw").await);
    let (extra, _) = pin(&everyone, "more.extra").await;
    assert_eq!(extra, "a.tlane:more.extra");
    // Whoever may only see the borrower does not learn whose rows these are.
    let tables = Some(["a.tlane:more".to_owned()].into());
    let limited = Caller { scope: Arc::new(Scope { tables, ..(*Scope::everything()).clone() }), ..caller() };
    assert_eq!(pin(&limited, "more.x").await.0, "a.tlane:more.x");
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_leaves_out_what_a_compaction_replaced() {
    let rig = Rig::new();
    let source = filled(&rig, 0..100).await;
    let first = rig.run(&source).await.commit.unwrap();
    rig.append(&target(&source, "numbers"), 100..200).await;
    let second = rig.run(&source).await.commit.unwrap();
    // What a compaction publishes, but with other rows, so that they can be told apart.
    let tables = rig.engine.stores().tables();
    let first = tables.read_commit(0, &first).await.unwrap().unwrap();
    let (parent, compacted_from) = (Some(second.clone()), Some(second.clone()));
    let next = tl_types::Commit { parent, compacted_from, ..first };
    let state = tables.resolve_head("main").await.unwrap().1;
    let read = tl_types::ReadSet {
        branch: "main".into(),
        expected_head: Some(second.clone()),
        ..Default::default()
    };
    tables.commit_cas("main", state.token.as_ref(), &read, &next).await.unwrap();
    let storage = rig.engine.storage_breakdown(&caller(), "main").await.unwrap();
    let a = storage.tables.iter().find(|table| table.names == ["a.tlane:a"]).unwrap();
    assert_eq!(a.versions.iter().map(|version| version.rows).collect::<Vec<_>>(), [100, 0]);
    assert!(a.versions[0].current);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_withdrawn_table_is_listed_with_its_last_version() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    rig.run(&source).await;
    let evicted = async || rig.engine.evicted_outputs(&caller(), "main").await.unwrap();
    assert!(evicted().await.is_empty());
    let done = rig.engine.withdraw(&caller(), "main", "a.tlane:a", false, &GcPolicy::default()).await;
    let commit = done.unwrap().commit.unwrap();
    rig.append(&target(&source, "numbers"), [3]).await;
    let found = evicted().await;
    let [lost] = found.as_slice() else { panic!("{found:?}") };
    assert_eq!(
        (lost.names.as_slice(), lost.columns.as_slice()),
        (&["a.tlane:a".to_owned()][..], &["value".to_owned()][..])
    );
    assert!(lost.withdrawn && lost.bytes.is_some_and(|bytes| bytes > 0));
    assert!(lost.at_ms.is_some());
    assert_eq!(lost.commit, Some(commit), "the later edit lacks it too, but did not drop it");
    rig.run(&source).await;
    assert!(evicted().await.is_empty(), "it is there again");
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_knows_when_a_result_went_once_its_history_is_gone() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    rig.run(&source).await;
    let done = rig.engine.withdraw(&caller(), "main", "a.tlane:a", false, &GcPolicy::default()).await;
    let withdrawn = done.unwrap().commit.unwrap();
    rig.append(&target(&source, "numbers"), [3]).await;
    let keys: Vec<_> = rig.keys().await.into_iter().filter(|key| key.contains(&withdrawn)).collect();
    assert_eq!(keys.len(), 1);
    rig.engine.stores().objects().delete_batch(&keys).await.unwrap();
    // Another process, which never saw that version.
    let later = Rig::reopen(rig.dir.clone(), rig.calls.clone(), |builder| builder);
    let found = later.engine.evicted_outputs(&caller(), "main").await.unwrap();
    let [lost] = found.as_slice() else { panic!("{found:?}") };
    assert_eq!((lost.names.as_slice(), lost.withdrawn), (&["a.tlane:a".to_owned()][..], true));
    assert_eq!((&lost.commit, lost.at_ms, &lost.run_id), (&None, None, &None));
}

#[tokio::test(flavor = "multi_thread")]
async fn versions_are_compared_by_code_results_and_costs() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    let before = rig.run(&source).await.commit.unwrap();
    let changed = compile_with(&rig.engine, SOURCE, &OPS.replace("x * 2", "x * 2 + 0"));
    rig.calls.set("double", |x| Ok(vec![x * 3]));
    let after = rig.run(&changed).await.commit.unwrap();
    let same = rig.engine.compare_commits(&caller(), &before, &before).await.unwrap();
    assert!(same.changes.is_empty() && same.outputs.is_empty(), "{same:?}");
    let found = rig.engine.compare_commits(&caller(), &before, "main").await.unwrap();
    assert_eq!((&found.from, &found.to), (&before, &after));
    // The new code gave the table another ID, but it still is the one with that name.
    let (old, new) = (target(&source, "a").node, target(&changed, "a").node);
    assert_ne!(old, new);
    let hash = |source: &tl_graph::Compilation, node| Some(source.graph.nodes[node].op_hash.clone());
    let operations: Vec<_> = found
        .changes
        .iter()
        .filter_map(|change| match change {
            Change::Operation { lineage, before, after } => Some((lineage, before.clone(), after.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(operations[..], [(&new.0, hash(&source, &old), hash(&changed, &new))]);
    assert!(found.changes.iter().any(|change| {
        matches!(change, Change::Metrics { lineage, worker_s: [Some(_), Some(_)], usd: [None, None], .. } if *lineage == new.0)
    }));
    let output = |found: &tl_engine::CommitComparison, name: &str| {
        found.outputs.iter().find(|output| output.names == [name]).unwrap().clone()
    };
    assert_eq!(found.outputs.len(), 2);
    let a = output(&found, "a.tlane:a");
    let (before, after) = (a.before.unwrap(), a.after.unwrap());
    assert_eq!((before.rows, after.rows, after.blocks, a.added_blocks), (2, 2, 1, None));
    assert!(after.bytes > 0 && before.version != after.version);

    // More rows of the same table are compared block by block.
    let numbers = target(&changed, "numbers");
    let before = rig.head().await.unwrap();
    rig.append(&numbers, [3]).await;
    let found = rig.engine.compare_commits(&caller(), &before, "main").await.unwrap();
    let numbers = output(&found, "a.tlane:numbers");
    assert_eq!(
        (numbers.added_blocks, numbers.removed_blocks, numbers.added_rows),
        (Some(1), Some(0), Some(1))
    );
    assert_eq!(found.outputs.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_is_told_by_table_and_version() {
    let rig = Rig::new();
    let source = filled(&rig, 0..5000).await;
    rig.run(&source).await;
    rig.engine.pin(&caller(), "main", None).await.unwrap();
    rig.append(&target(&source, "numbers"), 5000..6000).await;
    rig.run(&source).await;
    let stamp = rig.engine.gc_stamp(&caller()).await.unwrap();
    let policy = GcPolicy::default();
    let stale = rig.engine.gc_with(&caller(), GcMode::Manual, false, &policy, Some(stamp + 1)).await;
    assert!(matches!(stale, Err(Error::PlanStale)));
    rig.engine.gc_with(&caller(), GcMode::Manual, false, &policy, Some(stamp)).await.unwrap();

    let storage = rig.engine.storage_breakdown(&caller(), "main").await.unwrap();
    assert!(!storage.truncated && storage.failed_runs == 0);
    let bytes: u64 = storage.tables.iter().map(|table| table.bytes).sum();
    assert!(bytes > 0 && bytes + storage.other_bytes == storage.stored_bytes, "{storage:?}");
    assert_eq!(storage.collections.len(), 1);
    let total = |table: &StoredTable| table.bytes + table.shared_bytes;
    assert!(storage.tables.is_sorted_by_key(|table| std::cmp::Reverse(total(table))), "{storage:?}");
    let table = |name: &str| storage.tables.iter().find(|table| table.names == [name]).unwrap();
    let (numbers, a) = (table("a.tlane:numbers"), table("a.tlane:a"));
    assert!(numbers.source && !numbers.droppable && a.droppable && !a.source && a.in_code);
    assert_eq!(a.columns, ["value"]);
    assert_eq!(a.bytes, a.versions.iter().map(|version| version.own_bytes).sum::<u64>());
    let [newest, pinned, ..] = a.versions.as_slice() else { panic!("{a:?}") };
    assert!(newest.current && newest.rows == 6000 && newest.rebuild_s.is_some_and(|took| took > 0.0));
    assert_eq!((newest.keepers[0].kind, newest.keepers[0].name.as_str()), ("branch", "main"));
    assert_eq!((pinned.rows, pinned.keepers[0].kind, pinned.free_bytes), (5000, "pin", 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limited_caller_learns_about_its_tables_only() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2]).await;
    let before = rig.run(&source).await.commit.unwrap();
    for table in ["a.tlane:a", "a.tlane:b"] {
        rig.engine.withdraw(&caller(), "main", table, false, &GcPolicy::default()).await.unwrap();
    }
    let tables = Some(["a.tlane:a".to_owned()].into());
    let limited = Caller { scope: Arc::new(Scope { tables, ..(*Scope::everything()).clone() }), ..caller() };
    let told = |found: &dyn std::fmt::Debug| {
        let (text, b) = (format!("{found:?}"), target(&source, "b").node.0);
        assert!(
            !text.contains("a.tlane:b") && !text.contains("a.tlane:numbers") && !text.contains(&b),
            "{text}"
        );
    };
    let lost = rig.engine.evicted_outputs(&limited, "main").await.unwrap();
    told(&lost);
    assert_eq!((lost.len(), &lost[0].run_id), (1, &None));
    let found = rig.engine.compare_commits(&limited, &before, "main").await.unwrap();
    told(&found);
    assert_eq!(found.outputs.len(), 1);
    assert!(!found.changes.iter().any(|change| matches!(change, Change::Source(_))));
    match rig.engine.storage_breakdown(&limited, "main").await {
        Ok(storage) => told(&storage),
        Err(error) => assert!(matches!(error, Error::PermissionDenied(_)), "{error}"),
    }
}
