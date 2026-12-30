//! What tables take, by the names that the source gives them.
use std::sync::Arc;

use tl_api::BranchChange;
use tl_core::Map;
use tl_engine::{Engine, RunSubmission, StorageBreakdown, StoredTable};
use tl_graph::{LineageId, OpKind};
use tl_storage::read_pack_trailer;
use tl_tables::{CommitOutcome, Tables};
use tl_types::{Commit, ReadSet, TableRoot, TargetKey};

use super::{SOURCE, filled};
use crate::rig::{OPS, Rig, caller, compile, compile_with, submission, target};
use crate::stores::{Stores, request};

/// Its loop leaves results without a name.
pub(super) const LOOP: &str = "let start = [5]
let out = loop(max_iters = 6) until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = double(current.value)
  return current
}
let after = inc(double(out.value))
";

/// What the store takes, once every byte of it is accounted for and every table has a name.
pub(super) async fn breakdown(rig: &Rig) -> StorageBreakdown {
    breakdown_of(rig, "main").await
}

async fn breakdown_of(rig: &Rig, branch: &str) -> StorageBreakdown {
    let storage = rig.engine.storage_breakdown(&caller(), branch).await.unwrap();
    let bytes: u64 = storage.tables.iter().map(|table| table.bytes).sum();
    assert_eq!(bytes + storage.other_bytes, storage.stored_bytes, "{storage:?}");
    assert_eq!(storage.other.total(), storage.other_bytes, "{storage:?}");
    let other = &storage.other;
    let unnamed: Vec<_> = other.intermediates.iter().map(|entry| entry.bytes).collect();
    let cached: Vec<_> = other.unit_cache.iter().map(|entry| entry.bytes).collect();
    for (parts, whole) in [(unnamed, other.intermediates_bytes), (cached, other.unit_cache_bytes)] {
        assert_eq!(parts.iter().sum::<u64>(), whole, "{other:?}");
        assert!(parts.is_sorted_by(|a, b| a >= b) && !parts.contains(&0), "{other:?}");
    }
    assert!(storage.tables.iter().all(|table| !table.names.is_empty()), "{storage:?}");
    storage
}

pub(super) fn stored<'a>(storage: &'a StorageBreakdown, name: &str) -> &'a StoredTable {
    let mut found = storage.tables.iter().filter(|table| table.names.iter().any(|known| known == name));
    let table = found.next().unwrap_or_else(|| panic!("no {name} in {storage:?}"));
    assert!(found.next().is_none(), "{name} is there twice: {storage:?}");
    table
}

async fn commit(rig: &Rig, id: &str) -> Commit {
    rig.engine.stores().tables().read_commit(0, id).await.unwrap().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_counts_added_columns_with_their_table() {
    let rig = Rig::new();
    let text =
        "let base = [{ x: 1 }, { x: 2 }]\nstore let lab = base extend { store extra = double(base.x) }\n";
    let first = rig.run(&compile(&rig.engine, text)).await.commit.unwrap();
    let made = commit(&rig, &first).await;
    let (row, extra) = (&made.names["a.tlane:lab"], &made.names["a.tlane:lab.extra"]);
    assert_ne!(row, extra);
    let tables = rig.engine.stores().tables();
    let size = async |target| tables.stored_bytes(&made.tables[target]).await.unwrap();
    let (rows, added) = (size(row).await, size(extra).await);
    assert!(added > 0);
    let storage = breakdown(&rig).await;
    let [lab] = storage.tables.as_slice() else { panic!("{storage:?}") };
    assert_eq!((&lab.target, lab.versions.len()), (row, 1));
    assert_eq!(
        (lab.columns.as_slice(), lab.bytes),
        (&["x".to_owned(), "extra".to_owned()][..], rows + added)
    );

    // The rows stay as they are, but a column with other values is another version.
    rig.calls.set("double", |x| Ok(vec![x * 3]));
    rig.run(&compile_with(&rig.engine, text, &OPS.replace("x * 2", "x * 3"))).await;
    let storage = breakdown(&rig).await;
    let [lab] = storage.tables.as_slice() else { panic!("{storage:?}") };
    let [newest, oldest] = lab.versions.as_slice() else { panic!("{lab:?}") };
    assert!(newest.current && !oldest.current && newest.version != oldest.version);
    assert_eq!((oldest.own_bytes, oldest.free_bytes), (rows + added, added));
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_lists_no_results_without_a_name() {
    let rig = Rig::new();
    let source = compile(&rig.engine, LOOP);
    let id = rig.run(&source).await.commit.unwrap();
    let made = commit(&rig, &id).await;
    let unnamed = made.tables.keys().filter(|target| !made.names.values().any(|named| named == *target));
    assert!(unnamed.count() > 0, "{:?}", made.names);
    let storage = breakdown(&rig).await;
    let mut names: Vec<_> = storage.tables.iter().flat_map(|table| table.names.clone()).collect();
    names.sort();
    assert_eq!(names, ["a.tlane:after", "a.tlane:out", "a.tlane:start"]);
    assert!(storage.other.intermediates_bytes > 0, "{storage:?}");
    assert_eq!(storage.tables.len(), 3);
    // Each iteration has results of its own, under the hashes of the operations in the body.
    let inside = source.graph.nodes.values().find_map(|node| match &node.kind {
        OpKind::Loop { body, .. } => Some(body),
        _ => None,
    });
    let body: Vec<_> = inside.unwrap().nodes.values().map(|node| &node.op_hash).collect();
    let entries = &storage.other.intermediates;
    let of_body =
        entries.iter().filter(|entry| entry.op_hash.as_ref().is_some_and(|hash| body.contains(&hash)));
    assert!(of_body.count() > body.len(), "{entries:?}");
    assert!(entries.iter().all(|entry| entry.op_hash.is_some()), "{entries:?}");
    // The cache tells whose its entries are.
    assert!(storage.other.unit_cache.iter().all(|entry| entry.op_hash.is_some()), "{storage:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_keeps_a_table_together_across_edits_of_its_code() {
    let rig = Rig::new();
    let base = "let numbers = [1, 2, 3]\nstore let a = double(numbers.value)\n";
    let before = compile(&rig.engine, &format!("{base}store let old = inc(numbers.value)\n"));
    rig.run(&before).await;
    rig.calls.set("double", |x| Ok(vec![x * 3]));
    let after = compile_with(&rig.engine, base, &OPS.replace("x * 2", "x * 3"));
    rig.run(&after).await;
    assert_ne!(target(&before, "a"), target(&after, "a"));
    let storage = breakdown(&rig).await;
    let a = stored(&storage, "a.tlane:a");
    assert!(a.in_code && a.droppable && !a.source && !a.evicted);
    assert_eq!(a.target, target(&after, "a"));
    let [newest, oldest] = a.versions.as_slice() else { panic!("{a:?}") };
    assert!(newest.current && newest.free_bytes == 0 && !oldest.current);
    assert!(oldest.keepers.is_empty() && oldest.free_bytes > 0);
    assert_eq!((a.bytes, a.free_bytes), (newest.own_bytes + oldest.own_bytes, oldest.free_bytes));
    let old = stored(&storage, "a.tlane:old");
    assert!(!old.in_code && !old.droppable && old.free_bytes > 0);
    assert_eq!((&old.target, old.versions.len()), (&target(&before, "old"), 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_that_part_are_told_apart_by_their_current_names() {
    let rig = Rig::new();
    let text = |also: &str| {
        format!("let numbers = [1, 2]\nstore let a = double(numbers.value)\nstore let b = {also}\n")
    };
    // Both names stand for one result until the code of one changes.
    let before = compile(&rig.engine, &text("double(numbers.value)"));
    rig.run(&before).await;
    assert_eq!(breakdown(&rig).await.tables.len(), 2);
    let after = compile(&rig.engine, &text("inc(numbers.value)"));
    rig.run(&after).await;
    let storage = breakdown(&rig).await;
    for name in ["a", "b"] {
        let table = stored(&storage, &format!("a.tlane:{name}"));
        assert_eq!((table.names.len(), table.in_code, &table.target), (1, true, &target(&after, name)));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_an_unnamed_result_still_uses_cannot_be_freed() {
    let rig = Rig::new();
    let before = compile(
        &rig.engine,
        "let numbers = [1, 2, 3]\nstore let a = double(numbers.value)\nstore let b = inc(a.value)\n",
    );
    rig.run(&before).await;
    let after = compile(&rig.engine, "let numbers = [1, 2, 3]\nstore let b = inc(double(numbers.value))\n");
    let id = rig.run(&after).await.commit.unwrap();
    let (made, a) = (commit(&rig, &id).await, target(&before, "a"));
    assert!(
        made.tables.contains_key(&a) && !made.names.values().any(|named| *named == a),
        "{:?}",
        made.names
    );
    let storage = breakdown(&rig).await;
    let a = stored(&storage, "a.tlane:a");
    assert!(!a.in_code && !a.droppable && a.bytes > 0 && a.versions[0].keepers.is_empty());
    assert_eq!((a.free_bytes, a.versions[0].free_bytes), (0, 0));
}

/// Put `next` on the branch behind its head, as another process could.
async fn publish(rig: &Rig, branch: &str, next: Commit) -> String {
    let tables = rig.engine.stores().tables();
    let state = tables.resolve_head(branch).await.unwrap().1;
    let read = ReadSet { branch: branch.into(), expected_head: next.parent.clone(), ..Default::default() };
    match tables.commit_cas(branch, state.token.as_ref(), &read, &next).await.unwrap() {
        CommitOutcome::Published(id) => id,
        CommitOutcome::Conflict { .. } => panic!("somebody else moved {branch}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_that_an_undo_needs_cannot_be_freed() {
    let rig = Rig::new();
    let source = filled(&rig, [1, 2, 3]).await;
    rig.run(&source).await;
    rig.calls.set("double", |x| Ok(vec![x * 10]));
    rig.submit(&source, Some("REFRESH a.tlane:a")).await.unwrap();
    let storage = breakdown(&rig).await;
    let a = stored(&storage, "a.tlane:a");
    let old = a.versions.iter().find(|version| !version.current && version.rows == 3).unwrap();
    assert!(old.keepers.is_empty() && old.own_bytes > 0, "{a:?}");
    assert_eq!(old.free_bytes, 0, "UNREFRESH brings them back: {a:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn versions_of_another_store_stay_apart_from_equal_ones_here() {
    let up = Rig::new();
    let source = filled(&up, 1..=4).await;
    up.run(&source).await;
    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    here.engine.pull(&caller(), request(None)).await.unwrap();
    let sizes = |storage: &StorageBreakdown| {
        let mut sizes: Vec<_> =
            storage.tables.iter().map(|table| (table.names.clone(), table.bytes)).collect();
        sizes.sort();
        sizes
    };
    let before = breakdown(&here).await;
    assert!(before.tables.iter().all(|table| !table.imported && table.bytes > 0), "{before:?}");
    here.engine.fetch(&caller(), request(None)).await.unwrap();
    let remote = breakdown_of(&here, "remote:up/main").await;
    let local = breakdown(&here).await;
    for (storage, imported) in [(&local, false), (&remote, true)] {
        assert_eq!(sizes(storage), sizes(&before), "only what is here takes room: {storage:?}");
        let a = stored(storage, "a.tlane:a");
        assert!(a.in_code && a.imported == imported && a.droppable != imported, "{a:?}");
        let current: Vec<_> = a.versions.iter().filter(|version| version.current).collect();
        let [current] = current[..] else { panic!("{a:?}") };
        let keepers: Vec<_> = current.keepers.iter().map(|keeper| keeper.name.as_str()).collect();
        assert_eq!(keepers, [if imported { "remote:up/main" } else { "main" }]);
        assert_eq!(current.own_bytes == 0, imported, "{a:?}");
        assert!(a.versions.iter().any(|other| !other.current && other.version == current.version));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_belongs_to_the_first_commit_of_a_millisecond() {
    // Commits are looked at in the order of their IDs, so several histories try different ones.
    for turn in 0..6 {
        let rig = Rig::new();
        let done =
            rig.run(&compile(&rig.engine, "let numbers = [1, 2]\nlet a = double(numbers.value)\n")).await;
        let first = done.commit.unwrap();
        rig.engine.pin(&caller(), "main", None).await.unwrap();
        let made = commit(&rig, &first).await;
        let mut parent = first.clone();
        for later in ["second", "third", "fourth"] {
            let mut next = Commit { parent: Some(parent), ..made.clone() };
            next.git.run_id = format!("{later}-{turn}");
            // The columns got other names since.
            next.schemas.get_mut(&made.names["a.tlane:a"]).unwrap()[0].name = later.to_owned();
            next.created_ms += u64::from(later == "fourth");
            parent = publish(&rig, "main", next).await;
            if later == "third" {
                rig.engine.pin(&caller(), "main", None).await.unwrap();
            }
        }
        let storage = breakdown(&rig).await;
        let a = stored(&storage, "a.tlane:a");
        let [version] = a.versions.as_slice() else { panic!("{a:?}") };
        assert_eq!((&version.commit, &version.run_id), (&first, &made.git.run_id));
        assert!(version.current && version.rebuild_s.is_some() && version.keepers.len() == 3, "{a:?}");
        assert_eq!(a.columns, ["fourth"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_answer_still_knows_everything_in_use() {
    let rig = Rig::new();
    let source = compile(&rig.engine, SOURCE);
    let other = || RunSubmission { branch: "other".into(), ..submission(None) };
    let id = rig.engine.run(other(), &source).await.unwrap().commit.unwrap();
    // More tables than one answer has versions, on the branch that is read first.
    let mut many = Commit { parent: None, ..commit(&rig, &id).await };
    many.names.clear();
    many.tables.clear();
    many.schemas.clear();
    for place in 0..8193 {
        let target = TargetKey { node: LineageId(format!("{place:064x}")), port: None };
        many.names.insert(format!("a.tlane:t{place}"), target.clone());
        many.tables.insert(target, TableRoot::default());
    }
    publish(&rig, "main", many).await;
    let storage = breakdown(&rig).await;
    assert!(storage.truncated);
    let a = stored(&storage, "a.tlane:a");
    assert_eq!((a.versions[0].keepers[0].name.as_str(), a.free_bytes), ("other", 0));
}

/// Sizes of the objects under some prefixes.
async fn sizes_under(rig: &Rig, prefixes: &[&str]) -> u64 {
    let entries = rig.engine.stores().objects().list("", None, 10_000).await.unwrap();
    let wanted = entries.iter().filter(|entry| prefixes.iter().any(|prefix| entry.key.starts_with(prefix)));
    wanted.map(|entry| entry.len).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn what_belongs_to_no_table_is_told_by_its_kind() {
    let rig = Rig::new();
    let id =
        rig.run(&compile(&rig.engine, "let numbers = [1, 2]\nstore let a = double(numbers.value)\n")).await;
    let made = commit(&rig, &id.commit.unwrap()).await;
    let storage = breakdown(&rig).await;
    let other = &storage.other;
    assert_eq!(
        other.metadata_bytes,
        sizes_under(&rig, &["commits/", "manifests/", "refs/", "store.toml"]).await
    );
    assert_eq!(other.git_bytes, sizes_under(&rig, &["git/"]).await);
    let tables = rig.engine.stores().tables();
    let mut records = made.meta_extent.unwrap().len;
    for root in made.sys_tables.values() {
        records += tables.stored_bytes(root).await.unwrap();
    }
    assert!(!made.sys_tables.is_empty() && other.telemetry_bytes >= records, "{records} in {other:?}");
    // The cache has the results of the named tables too, which count there, and its own proofs of them.
    assert!(other.intermediates_bytes == 0 && other.unit_cache_bytes > 0, "{other:?}");
    // Every chunk of every pack is told, so that only what is around them is left.
    let named: u64 = storage.tables.iter().map(|table| table.bytes).sum();
    let (mut packs, mut chunks) = (0, 0);
    for key in rig.keys().await.into_iter().filter(|key| key.starts_with("packs/")) {
        let (pack, _) = rig.engine.stores().objects().get(&key).await.unwrap().unwrap();
        packs += pack.len() as u64;
        chunks += read_pack_trailer(&pack).unwrap().iter().map(|chunk| chunk.len).sum::<u64>();
    }
    assert_eq!(chunks, named + other.unit_cache_bytes + other.telemetry_bytes);
    assert_eq!(packs, chunks + other.overhead_bytes);
}

#[tokio::test(flavor = "multi_thread")]
async fn results_that_only_the_cache_has_count_for_it() {
    let rig = Rig::new();
    let text = |call: &str| format!("let numbers = [1, 2, 3]\nstore let a = {call}(numbers.value)\n");
    rig.run(&compile(&rig.engine, &text("double"))).await;
    let other = RunSubmission { branch: "other".into(), ..submission(None) };
    rig.engine.run(other, &compile(&rig.engine, &text("inc"))).await.unwrap();
    let before = breakdown(&rig).await;
    let a = stored(&before, "a.tlane:a");
    let lost = a.versions.iter().find(|version| !version.current).unwrap().own_bytes;
    rig.engine.change_branch(&caller(), "other", &BranchChange::Delete).await.unwrap();
    let after = breakdown(&rig).await;
    assert_eq!(stored(&after, "a.tlane:a").versions.len(), 1);
    assert!(lost > 0);
    let of_inc = |storage: &StorageBreakdown| {
        let source = compile(&rig.engine, &text("inc"));
        let hash = source.graph.nodes[&target(&source, "a").node].op_hash.clone();
        let mut found = storage.other.unit_cache.iter().filter(|entry| entry.op_hash.as_ref() == Some(&hash));
        found.next().map_or(0, |entry| entry.bytes)
    };
    assert_eq!(of_inc(&after), of_inc(&before) + lost);
    assert_eq!(after.other.unit_cache_bytes, before.other.unit_cache_bytes + lost);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_another_store_has_takes_no_room_here() {
    let up = Rig::new();
    up.run(&compile(&up.engine, LOOP)).await;
    let known = Stores(Map::from([("store://up".to_owned(), up.dir.path().to_owned())]));
    let here = Rig::with(|builder| builder.remotes(Arc::new(known)));
    let fetched = here.engine.fetch(&caller(), request(None)).await.unwrap();
    let there = breakdown(&up).await.other;
    assert!(there.intermediates_bytes > 0 && there.unit_cache_bytes > 0 && there.telemetry_bytes > 0);
    let tables = here.engine.stores().tables();
    let made = tables.read_commit(fetched.origin, &fetched.commit).await.unwrap().unwrap();
    let unnamed = made.tables.keys().any(|target| !made.names.values().any(|named| named == target));
    assert!(unnamed && made.meta_extent.is_some() && !made.sys_tables.is_empty());
    let storage = breakdown_of(&here, "remote:up/main").await;
    assert!(storage.tables.iter().all(|table| table.imported && table.bytes == 0), "{storage:?}");
    let other = &storage.other;
    assert_eq!((other.intermediates_bytes, other.unit_cache_bytes, other.telemetry_bytes), (0, 0, 0));
    assert!(other.metadata_bytes > 0, "{other:?}");
}
