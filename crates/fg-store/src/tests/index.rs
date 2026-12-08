use crate::commit::StoreCatalog;
use crate::index::*;
use crate::objstore::Store;
use crate::store::{encode_batch, write_edge};
use arrow_array::{BinaryArray, Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_model::edge::{CommitOp, IndexValue};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[tokio::test]
async fn lsm_binary_zstd_footer_byte_sharding_and_nosuchkey_miss() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let k1 = Key::derive(Domain::Cell, &[b"cat"]);
    let k2 = Key::derive(Domain::Cell, &[b"dog"]);
    let k3 = Key::derive(Domain::Cell, &[b"fox"]);

    let r1 = LsmRun::build(
        0,
        vec![
            (k1, IndexValue::EdgeRef { edge_file: "edges/dead.lance".into(), row: 0, count: 1 }),
            (k2, IndexValue::EdgeRef { edge_file: "edges/live.lance".into(), row: 1, count: 1 }),
        ],
    );
    // Verify FGLM binary + Zstd format and 2-level footer.
    let encoded = encode_lsm_run(&r1).unwrap();
    assert_eq!(&encoded[..4], LSM_MAGIC);
    assert_eq!(&encoded[encoded.len() - 4..], LSM_MAGIC);
    let footer = decode_lsm_footer(&encoded).unwrap();
    assert_eq!(footer.entry_count, 2);
    assert_eq!(footer.block_fences.len(), 1);
    assert_eq!(decode_lsm_run(&encoded).unwrap(), r1);

    let f1 = write_lsm_run(&store, "index/fn1/l0_1.lsm", &r1).await.unwrap();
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

    // Probe with RootFences + missing run (NoSuchKey -> cache miss, never error).
    let fences =
        BTreeMap::from([("index/fn1/l0_1.lsm".into(), f1.clone()), ("index/fn1/l0_2.lsm".into(), f2)]);
    let hits = probe_lsm_batch(
        &store,
        &["index/fn1/missing.lsm".into(), "index/fn1/l0_1.lsm".into(), "index/fn1/l0_2.lsm".into()],
        &fences,
        &[k1, k2, k3],
    )
    .await
    .unwrap();
    assert_eq!(hits.len(), 3);

    // Tampered RootFence must be caught on probe against the 2-level footer.
    let mut bad_fence = f1;
    bad_fence.entry_count = 999;
    let bad_map = BTreeMap::from([("index/fn1/l0_1.lsm".into(), bad_fence)]);
    assert!(probe_lsm_batch(&store, &["index/fn1/l0_1.lsm".into()], &bad_map, &[k2]).await.is_err());

    // Compact L0 -> L1 with byte-size sharding (shard_max_bytes = 30 -> each 29B inline entry gets its own shard).
    let tomb = BTreeSet::from(["edges/dead.lance".into()]);
    let l1_fences = compact_lsm_runs(&store, &cat, "fn1", 1, 30, &tomb, 200, |_file, row, _| {
        Some((row as f64 * 1.5).to_le_bytes().to_vec())
    })
    .await
    .unwrap();
    assert_eq!(l1_fences.len(), 2);

    let l1_refs: Vec<String> = cat.key_map_runs("fn1").await.unwrap().into_iter().map(|(_, r)| r).collect();
    let l1_fence_map: BTreeMap<String, RootFence> =
        l1_fences.into_iter().map(|f| (f.run_ref.clone(), f)).collect();
    let after = probe_lsm_batch(&store, &l1_refs, &l1_fence_map, &[k1, k2, k3]).await.unwrap();
    assert!(!after.contains_key(&k1));
    assert_eq!(after.get(&k2), Some(&IndexValue::Inline(1.5_f64.to_le_bytes().to_vec())));
    assert_eq!(after.get(&k3), Some(&IndexValue::Inline(3.0_f64.to_le_bytes().to_vec())));
}

#[tokio::test]
async fn compact_byte_sharding_has_no_256_shard_cap() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let entries: Vec<(Key, IndexValue)> = (0u32..270)
        .map(|i| (Key::derive(Domain::Cell, &[&i.to_le_bytes()]), IndexValue::Inline(vec![i as u8; 8])))
        .collect();
    let run = LsmRun::build(0, entries);
    write_lsm_run(&store, "index/big/l0.lsm", &run).await.unwrap();
    cat.commit(
        &store,
        vec![CommitOp::RegisterKeyMapRun {
            map_id: "big".into(),
            level: 0,
            run_ref: "index/big/l0.lsm".into(),
        }],
        10,
    )
    .await
    .unwrap();

    // 1 entry per shard (~29B > 20B) -> 270 shards (> 256!).
    let fences =
        compact_lsm_runs(&store, &cat, "big", 1, 20, &BTreeSet::new(), 20, |_, _, _| None).await.unwrap();
    assert_eq!(fences.len(), 270);
}

#[tokio::test]
async fn resolve_edge_ref_reads_exact_slice_and_handles_missing() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("label", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
        ],
    )
    .unwrap();
    let edge = Key::derive(Domain::Edge, &[b"e1"]);
    let group = Key::derive(Domain::Group, &[b"g1"]);
    let (edge_file, _) = write_edge(&store, edge, group, &batch).await.unwrap();

    let hit = IndexValue::EdgeRef { edge_file, row: 1, count: 2 };
    let resolved = resolve_edge_ref(&store, &hit).await.unwrap().unwrap();
    assert_eq!(resolved.num_rows(), 2);
    let labels = resolved.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!((labels.value(0), labels.value(1)), ("b", "c"));

    let missing = IndexValue::EdgeRef { edge_file: "edges/gone.lance".into(), row: 0, count: 1 };
    assert!(resolve_edge_ref(&store, &missing).await.unwrap().is_none());

    // Inline raw bytes resolve directly with 0 GETs.
    let raw_inline = IndexValue::Inline(vec![1, 2, 3, 4]);
    let rb_raw = resolve_edge_ref(&store, &raw_inline).await.unwrap().unwrap();
    assert_eq!(rb_raw.num_rows(), 1);
    assert_eq!(rb_raw.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), &[1, 2, 3, 4]);

    // Inline Arrow IPC batch resolves directly with 0 GETs.
    let ipc_inline = IndexValue::Inline(encode_batch(&batch.slice(0, 1)).unwrap());
    let rb_ipc = resolve_edge_ref(&store, &ipc_inline).await.unwrap().unwrap();
    assert_eq!(rb_ipc.num_rows(), 1);
    assert_eq!(rb_ipc.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "a");
}

#[tokio::test]
async fn multi_block_lsm_range_get_probes_only_matching_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    let entries: Vec<(Key, IndexValue)> = (0u32..200)
        .map(|i| {
            (Key::derive(Domain::Cell, &[&i.to_le_bytes()]), IndexValue::Inline(i.to_le_bytes().to_vec()))
        })
        .collect();
    let run = LsmRun::build(1, entries);
    let encoded = encode_lsm_run(&run).unwrap();
    let footer = decode_lsm_footer(&encoded).unwrap();
    assert_eq!(footer.block_fences.len(), 4); // ceil(200 / 64) = 4 independent Zstd blocks
    assert_eq!(decode_lsm_run(&encoded).unwrap(), run);

    let fence = write_lsm_run(&store, "index/multi/l1.lsm", &run).await.unwrap();
    let fences = BTreeMap::from([(fence.run_ref.clone(), fence)]);
    let k_first = run.entries[0].0;
    let k_mid = run.entries[100].0;
    let k_last = run.entries[199].0;
    let k_miss = Key::derive(Domain::Cell, &[b"not-present"]);
    let hits =
        probe_lsm_batch(&store, &["index/multi/l1.lsm".into()], &fences, &[k_first, k_mid, k_last, k_miss])
            .await
            .unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits.get(&k_first), Some(&run.entries[0].1));
    assert_eq!(hits.get(&k_mid), Some(&run.entries[100].1));
    assert_eq!(hits.get(&k_last), Some(&run.entries[199].1));
}

#[tokio::test]
async fn id_lsm_write_and_probe_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let f1 = write_id_lsm(&store, &cat, "cases", 1, &["u1", "u2", "u3"], 100).await.unwrap();
    let f2 = write_id_lsm(&store, &cat, "cases", 2, &["u2", "u4"], 200).await.unwrap();
    let fences = BTreeMap::from([(f1.run_ref.clone(), f1), (f2.run_ref.clone(), f2)]);

    let found = probe_id_lsm(&store, &cat, "cases", &fences, &["u1", "u2", "u4", "missing"]).await.unwrap();
    assert_eq!(found.get("u1"), Some(&(1, 0)));
    assert_eq!(found.get("u2"), Some(&(2, 0))); // newer group_seq wins!
    assert_eq!(found.get("u4"), Some(&(2, 1)));
    assert!(!found.contains_key("missing"));
}

#[test]
fn id_loc_roundtrip() {
    let v = encode_id_loc(42, 999);
    assert_eq!(decode_id_loc(&v).unwrap(), (42, 999));
}
