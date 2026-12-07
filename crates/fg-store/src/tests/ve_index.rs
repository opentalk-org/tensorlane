use crate::objstore::Store;
use crate::ve_commit::VeCatalog;
use crate::ve_index::*;
use fg_model::edge::{CommitOp, IndexValue};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet};

#[tokio::test]
async fn lsm_probe_compaction_inlining_sharding_and_nosuchkey_miss() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = VeCatalog::open_memory().await.unwrap();

    let k1 = Key::derive(Domain::Cell, &[b"cat"]);
    let k2 = Key::derive(Domain::Cell, &[b"dog"]);
    let k3 = Key::derive(Domain::Cell, &[b"fox"]);

    // L0 run 1 (edge_1 will be tombstoned, edge_2 survives)
    let r1 = LsmRun::build(
        0,
        vec![
            (k1, IndexValue::EdgeRef { edge_file: "edges/dead.lance".into(), row: 0, count: 1 }),
            (k2, IndexValue::EdgeRef { edge_file: "edges/live.lance".into(), row: 1, count: 1 }),
        ],
    );
    let f1 = write_lsm_run(&store, "index/fn1/l0_1.lsm", &r1).await.unwrap();

    // L0 run 2
    let r2 = LsmRun::build(
        0,
        vec![(k3, IndexValue::EdgeRef { edge_file: "edges/live.lance".into(), row: 2, count: 1 })],
    );
    let f2 = write_lsm_run(&store, "index/fn1/l0_2.lsm", &r2).await.unwrap();

    cat.commit(
        &store,
        vec![
            CommitOp::RegisterKeyMapRun {
                map_id: "fn1".into(),
                level: 0,
                run_ref: "index/fn1/l0_1.lsm".into(),
            },
            CommitOp::RegisterKeyMapRun {
                map_id: "fn1".into(),
                level: 0,
                run_ref: "index/fn1/l0_2.lsm".into(),
            },
        ],
        100,
    )
    .await
    .unwrap();

    // Probe with RootFences + simulate missing run (NoSuchKey -> cache miss, never error!)
    let fences = BTreeMap::from([("index/fn1/l0_1.lsm".into(), f1), ("index/fn1/l0_2.lsm".into(), f2)]);
    let hits = probe_lsm_batch(
        &store,
        &["index/fn1/missing.lsm".into(), "index/fn1/l0_1.lsm".into(), "index/fn1/l0_2.lsm".into()],
        &fences,
        &[k1, k2, k3],
    )
    .await
    .unwrap();
    assert_eq!(hits.len(), 3);

    // Compact L0 -> L1: drops tombstoned edges/dead.lance, materializes <=32B inline floats, shards @ 1 entry!
    let tomb = BTreeSet::from(["edges/dead.lance".into()]);
    let l1_fences = compact_lsm_runs(&store, &cat, "fn1", 1, 1, &tomb, 200, |_file, row, _| {
        Some((row as f64 * 1.5).to_le_bytes().to_vec())
    })
    .await
    .unwrap();
    assert_eq!(l1_fences.len(), 2); // k2 and k3 in 2 range shards; k1 dropped!

    let l1_refs: Vec<String> = cat.key_map_runs("fn1").await.unwrap().into_iter().map(|(_, r)| r).collect();
    assert_eq!(l1_refs.len(), 2);
    let l1_fence_map: BTreeMap<String, RootFence> =
        l1_fences.into_iter().map(|f| (f.run_ref.clone(), f)).collect();
    let after = probe_lsm_batch(&store, &l1_refs, &l1_fence_map, &[k1, k2, k3]).await.unwrap();
    assert!(!after.contains_key(&k1)); // tombstoned edge dropped!
    assert_eq!(after.get(&k2), Some(&IndexValue::Inline(1.5_f64.to_le_bytes().to_vec())));
    assert_eq!(after.get(&k3), Some(&IndexValue::Inline(3.0_f64.to_le_bytes().to_vec())));
}

#[test]
fn id_loc_roundtrip() {
    let v = encode_id_loc(42, 999);
    assert_eq!(decode_id_loc(&v).unwrap(), (42, 999));
}
