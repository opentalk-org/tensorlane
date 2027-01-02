//! Copies of some tables, which bring nothing of the others.
use std::sync::Arc;

use arrow_array::BinaryArray;
use tl_graph::TypeSpec;
use tl_objects::{ObjectRouter, Objects, Payload};
use tl_run::GcPolicy;
use tl_storage::read_pack_trailer;
use tl_tables::{EditOp, OverlayRequest, Replacement, TableStore, Tables};
use tl_types::{GcMode, TableRoot};

use crate::support::*;

struct Two {
    here: Fixture,
    /// The same store, which also knows the other one as 7.
    both: TableStore,
    far: Arc<Counted>,
    there: TableStore,
}

fn two() -> Two {
    let here = fixture(0);
    let far = Counted::open(&here.dir, "far");
    let mut router = ObjectRouter::new(here.objects.clone());
    router.register(7, far.clone());
    let both = tables(&here.dir, &router, here.objects.clone(), 0);
    let there = tables(&here.dir, &ObjectRouter::new(far.clone()), far.clone(), 0);
    Two { here, both, far, there }
}

impl Two {
    async fn copy(&self, table: &TableRoot) -> (TableRoot, u64) {
        let (mut copies, copied) =
            self.both.transfer_tables(0, &self.there, std::slice::from_ref(table)).await.unwrap();
        (copies.pop().unwrap(), copied)
    }
}

/// Objects of a store that contain `part`.
async fn with(objects: &Counted, part: &[u8]) -> Vec<String> {
    let mut found = Vec::new();
    for key in objects.keys("").await {
        let (data, _) = objects.get(&key).await.unwrap().unwrap();
        if data.windows(part.len()).any(|window| window == part) {
            found.push(key);
        }
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pack_that_compaction_shared_gives_away_one_table_only() {
    let two = two();
    let Fixture { objects, store, .. } = &two.here;
    let columns = schema(&[("mark", TypeSpec::Bytes), ("filler", TypeSpec::Bytes)]);
    let bytes = |seed, len| Arc::new(BinaryArray::from_iter_values([noise(seed, len)])) as _;
    let mut kept = Vec::new();
    for seed in [1, 2] {
        let rows = batch(&columns, vec![bytes(seed, 3000), bytes(seed + 10, 90_000)]);
        let table = store.write_table(write(&columns, vec![rows])).await.unwrap();
        kept.push(store.project(&table, &[0]).await.unwrap());
    }
    let pair = [(target("a"), kept[0].clone()), (target("b"), kept[1].clone())];
    publish(store, objects, "main", commit(pair, "r")).await;
    let report = store.gc(GcMode::Compact, false, &GcPolicy::default()).await.unwrap();
    assert_eq!(report.compacted_packs, 2);
    let head = store.resolve_head("main").await.unwrap().0.unwrap();
    let head = store.read_commit(0, &head).await.unwrap().unwrap();
    let (a, b) = (&head.tables[&target("a")], &head.tables[&target("b")]);
    let (ours, others) = (noise(1, 3000), noise(2, 3000));
    let (ours, others) = (&ours[100..200], &others[100..200]);
    let holding = with(objects, ours).await;
    let shared: Vec<_> =
        with(objects, others).await.into_iter().filter(|key| holding.contains(key)).collect();
    assert_eq!(shared.len(), 1, "one pack has both");

    let (copy, copied) = two.copy(a).await;
    assert_eq!(copied, two.far.keys("").await.len() as u64);
    assert_eq!(with(&two.far, others).await, [""; 0]);
    let hash = blake3::hash(&noise(2, 3000));
    assert_eq!(with(&two.far, hash.as_bytes()).await, [""; 0]);
    assert_eq!(with(&two.far, ours).await.len(), 1);
    let narrow = columns[..1].to_vec();
    assert_eq!(read(&two.there, request(&copy, &narrow)).await, read(store, request(a, &narrow)).await);

    // Both together are all that the pack has, so it stays as it is.
    let roots = [a.clone(), b.clone()];
    let (copies, copied) = two.both.transfer_tables(0, &two.there, &roots).await.unwrap();
    assert_eq!((copies, copied), (roots.to_vec(), 1));
    assert!(two.far.keys("packs/").await.contains(&shared[0]));
}

#[tokio::test(flavor = "multi_thread")]
async fn index_pages_of_other_columns_and_versions_stay() {
    let two = two();
    let store = &two.here.store;
    let large = store.write_table(write(&keyed(), vec![rows(0..70_000, "secret")])).await.unwrap();
    let (copy, _) = two.copy(&large).await;
    assert_eq!(copy, large, "nothing else is in its objects");
    for key in two.far.keys("").await {
        two.far.delete_batch(&[key]).await.unwrap();
    }

    // The statistics of a column are in the same file as the indexes of the others.
    let ids = store.project(&large, &[0]).await.unwrap();
    assert!(ids.row_tree_root.is_some() && !with(&two.here.objects, b"secret").await.is_empty());
    let (copy, copied) = two.copy(&ids).await;
    assert_eq!(copied, two.far.keys("").await.len() as u64);
    assert_eq!(with(&two.far, b"secret").await, [""; 0]);
    let only = keyed()[..1].to_vec();
    assert_eq!(read(&two.there, request(&copy, &only)).await, read(store, request(&ids, &only)).await);
    assert!(two.far.keys("manifests/").await.len() > 1, "its indexes are written in parts");
    let known = batch(&only, vec![ints([0, 35_000, 69_999])]);
    let again = EditOp::Upsert { key_col: "id".into(), batch: known };
    let again = two.there.edit_table(&copy, &only, &[again]).await.unwrap();
    assert_eq!(again.rows, 70_000, "every key is found");

    // An overlay and what is behind it both arrive.
    let text = schema(&[("text", TypeSpec::Str)]);
    let change =
        Replacement { block: 1, start_row: 0, columns: vec![1], rows: batch(&text, vec![texts(["new"])]) };
    let slices = store.write_overlays("main", &large, &keyed(), vec![change]).await.unwrap();
    let shown = OverlayRequest { base: large.clone(), slices, keep_refresh_base: true };
    let shown = store.apply_overlay(shown).await.unwrap();
    let (copy, _) = two.copy(&shown).await;
    assert_eq!(pairs(&two.there, &copy).await, pairs(store, &shown).await);
    let back = two.there.rollback_overlay(&copy).unwrap();
    assert_eq!(pairs(&two.there, &back).await, pairs(store, &large).await);
    assert!(two.both.transfer_tables(0, &two.both, &[large]).await.is_err(), "it is the same store");
}

#[tokio::test(flavor = "multi_thread")]
async fn bytes_that_no_trailer_lists_stay() {
    for at_end in [true, false] {
        let two = two();
        let Fixture { objects, store, .. } = &two.here;
        let table = store.write_table(write(&keyed(), vec![rows(0..3, "a")])).await.unwrap();
        let key = objects.keys("packs/").await.pop().unwrap();
        let (data, _) = objects.get(&key).await.unwrap().unwrap();
        let chunks = read_pack_trailer(&data).unwrap();
        let mut data = data.to_vec();
        let end = |i: usize| (chunks[i].offset + chunks[i].len) as usize;
        if at_end {
            data.splice(end(chunks.len() - 1)..end(chunks.len() - 1), *b"hidden");
        } else {
            assert!(chunks[1].offset as usize >= end(0) + 6, "there is padding");
            data[end(0)..end(0) + 6].copy_from_slice(b"hidden");
        }
        objects.put(&key, Payload::Bytes(data.into())).await.unwrap();
        assert_eq!(with(objects, b"hidden").await, std::slice::from_ref(&key));

        let (copy, _) = two.copy(&table).await;
        assert_eq!(with(&two.far, b"hidden").await, [""; 0]);
        assert!(!two.far.keys("packs/").await.contains(&key));
        assert_eq!(pairs(&two.there, &copy).await, pairs(store, &table).await);
    }
}
