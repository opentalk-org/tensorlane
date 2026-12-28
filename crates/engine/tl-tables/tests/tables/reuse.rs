use tl_tables::{ReuseHit, ReuseQuery, Tables};
use tl_types::Extent;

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
