use tl_core::Map;
use tl_refs::{ObjectRefs, RefKeys, Refs};
use tl_storage::{Storage, TreeEdit};
use tl_tables::{CacheRef, Parts, ReuseHit, ReuseQuery, TableStore, Tables, encode_cbor, table_version};
use tl_types::{Completion, Extent, PortCompletion, UnitKey};

use crate::support::*;

fn input(i: u64) -> [u8; 32] {
    *blake3::hash(&i.to_le_bytes()).as_bytes()
}

fn hits(range: std::ops::Range<u64>, key: &str) -> Vec<ReuseHit> {
    let extent = Extent { key: key.into(), len: 10, ..Extent::default() };
    range.map(|i| ReuseHit { input_hash: input(i), extent: extent.clone(), row_idx: i }).collect()
}

fn query(op_hash: &str, answer_mark: &str, range: std::ops::Range<u64>) -> ReuseQuery {
    ReuseQuery {
        op_hash: op_hash.into(),
        answer_mark: answer_mark.into(),
        input_hashes: range.map(input).collect(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn values_are_found_by_operation_mark_and_input() {
    let Fixture { objects, store, .. } = &fixture(0);
    assert_eq!(store.probe_reuse(&query("op", "m", 0..3)).await.unwrap(), vec![None; 3]);
    objects.take();
    assert!(store.record_reuse("main", "op", "m", &hits(0..20_000, "packs/main/a.pk")).await.unwrap());
    let Requests { puts, .. } = objects.take();
    assert_eq!(puts, 3, "a pack, a tree and the ref for any number of values");
    let found = store.probe_reuse(&query("op", "m", 19_990..20_010)).await.unwrap();
    let expected: Vec<_> = hits(19_990..20_000, "packs/main/a.pk").into_iter().map(Some).collect();
    assert_eq!((&found[..10], &found[10..]), (&expected[..], &[const { None }; 10][..]));
    for (op, mark) in [("other", "m"), ("op", "n")] {
        assert_eq!(store.probe_reuse(&query(op, mark, 0..50)).await.unwrap(), vec![None; 50]);
    }
    // Filters live in the tree, so misses read hardly anything beyond its pages.
    objects.take();
    store.probe_reuse(&query("op", "m", 50_000..50_100)).await.unwrap();
    let Requests { bytes, .. } = objects.take();
    assert!(bytes < 1 << 20, "read {bytes} bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn newest_value_wins_through_merges() {
    let Fixture { store, .. } = &fixture(0);
    for round in 0..40 {
        let key = format!("packs/main/{round}.pk");
        assert!(store.record_reuse("main", "op", "m", &hits(round..round + 300, &key)).await.unwrap());
    }
    let found = store.probe_reuse(&query("op", "m", 0..340)).await.unwrap();
    for (i, hit) in found.into_iter().enumerate() {
        let newest = (i < 339).then(|| format!("packs/main/{}.pk", i.min(39)));
        assert_eq!(hit.map(|hit| hit.extent.key), newest, "input {i}");
    }
}

/// What each operation has in the cache of `store`, which adds up to what the cache has.
async fn by_op(store: &TableStore, known: &Map<String, String>) -> Map<Option<String>, u64> {
    let mut parts = Parts::default();
    let found = store.add_cache_parts_by_op(known, &mut parts).await.unwrap();
    assert_eq!(found.values().sum::<u64>(), parts.bytes());
    assert_eq!(store.add_cache_parts(&mut Parts::default()).await.unwrap(), parts.bytes());
    assert_eq!(store.add_cache_parts(&mut parts).await.unwrap(), 0, "nothing counts twice");
    found
}

fn some(op: &str) -> Option<String> {
    Some(op.into())
}

#[tokio::test(flavor = "multi_thread")]
async fn merges_keep_the_operation_of_each_value() {
    let Fixture { store, .. } = &fixture(0);
    // The segments of each bucket are merged once there are 16 of them.
    let record = async |op: &str, round: u64| {
        let key = format!("packs/main/{op}-{round}.pk");
        assert!(store.record_reuse("main", op, "", &hits(0..2_000, &key)).await.unwrap());
    };
    for round in 0..20 {
        record("one", round).await;
    }
    let single = by_op(store, &Map::new()).await;
    assert_eq!(single.keys().collect::<Vec<_>>(), [&some("one")], "{single:?}");
    for round in 0..20 {
        record(["one", "two"][round as usize % 2], 100 + round).await;
    }
    let mixed = by_op(store, &Map::new()).await;
    assert!(mixed[&some("one")] > 0 && mixed[&some("two")] > 0, "{mixed:?}");
    assert!(mixed[&None] > 0, "a merged index of both belongs to neither: {mixed:?}");
    for (op, last) in [("one", 118), ("two", 119)] {
        let found = store.probe_reuse(&query(op, "", 0..2_000)).await.unwrap();
        let expected = format!("packs/main/{op}-{last}.pk");
        assert!(found.into_iter().all(|hit| hit.unwrap().extent.key == expected), "{op}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_results_count_for_their_operation() {
    let Fixture { objects, store, .. } = &fixture(0);
    let refs = ObjectRefs::new(objects.clone());
    let mut edits = Vec::new();
    let mut expected = Map::new();
    let mut known = Map::new();
    for (i, (rows, op_hash)) in
        [(0..50, some("named")), (50..200, None), (200..500, None)].into_iter().enumerate()
    {
        let table = store.write_table(write(&keyed(), vec![super::support::rows(rows, "v")])).await.unwrap();
        let bytes = store.stored_bytes(&table).await.unwrap();
        assert!(bytes > 0);
        // An older entry does not name its operation, but a version that has the same table may.
        if i == 1 {
            known.insert(table_version(&table).unwrap(), "found".to_owned());
        }
        expected.insert(op_hash.clone().or_else(|| (i == 1).then(|| "found".into())), bytes);
        let port = PortCompletion { port: String::new(), rows: table.rows, table };
        let key = format!("{i:064x}");
        let unit =
            Completion { unit_key: UnitKey(key.clone()), ports: vec![port], op_hash, ..Default::default() };
        edits.push(TreeEdit { key: key.into_bytes(), value: Some(encode_cbor(&unit).unwrap().into()) });
    }
    let root = store.storage().tree_update(None, &edits).await.unwrap();
    let body = encode_cbor(&CacheRef { root }).unwrap();
    assert!(refs.cas(RefKeys::cache_units(), None, Some(body.into())).await.unwrap());
    assert_eq!(by_op(store, &known).await, expected);
}
