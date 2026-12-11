use crate::commit::StoreCatalog;
use crate::objstore::Store;
use crate::sql::*;
use crate::store::{compute_group_stats, read_group, record_run_snapshot, write_edge, write_group};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_model::edge::{DelBitmap, GroupStats};
use fg_model::ids::{Domain, Key};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn sql_provider_projection_pushdown_zone_map_pruning_and_fast_count() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    // Group 1: low mos (max 3.5) — intentionally NOT written to store so any read would fail!
    let g1 = Key::derive(Domain::Group, &[b"pruned_group_1"]);
    let missing_edge = Key::derive(Domain::Edge, &[b"missing_mos"]);
    let st1 =
        GroupStats { group: g1, row_count: 2, min_f64: Some(3.1), max_f64: Some(3.5), ..Default::default() };

    // Group 2: high mos (max 4.8), 2 rows, row 0 deleted!
    let base_schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let b2 = RecordBatch::try_new(base_schema.clone(), vec![Arc::new(StringArray::from(vec!["fox", "owl"]))])
        .unwrap();
    let (g2, _) = write_group(&store, &b2).await.unwrap();
    let mos_schema = Arc::new(Schema::new(vec![Field::new("mos", DataType::Float64, false)]));
    let m2 = RecordBatch::try_new(mos_schema, vec![Arc::new(Float64Array::from(vec![4.2, 4.8]))]).unwrap();
    let edge_mos = Key::derive(Domain::Edge, &[b"mos"]);
    write_edge(&store, edge_mos, g2, &m2).await.unwrap();
    let st2 = compute_group_stats(g2, &m2, 0);

    let full_schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("mos", DataType::Float64, false),
    ]));
    let spec = TableSpec {
        schema: full_schema.clone(),
        base_cols: vec!["text".into()],
        groups: vec![
            GroupBinding {
                group: g1,
                del_bitmap: DelBitmap::Empty,
                mask_bits: None,
                stats: BTreeMap::from([("mos".into(), st1)]),
                edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(missing_edge))]),
                seq: 0,
                ext_meta: None,
                row_count: None,
            },
            GroupBinding {
                group: g2,
                del_bitmap: DelBitmap::from_offsets(vec![0]), // "fox" deleted!
                mask_bits: None,
                stats: BTreeMap::from([("mos".into(), st2)]),
                edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(edge_mos))]),
                seq: 0,
                ext_meta: None,
                row_count: None,
            },
        ],
    };

    // Tier 1 fast_count fast path in query_ve_sql answers COUNT(*) in RAM without touching g1!
    assert_eq!(spec.fast_count(), Some(3));
    let tables = BTreeMap::from([("clips".into(), spec.clone())]);
    let cnt = query_ve_sql(&store, &tables, "SELECT COUNT(*) FROM clips").await.unwrap();
    let cnt_val = cnt[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
    assert_eq!(cnt_val, 3);

    // GroupTableProvider zone-map pruning skips g1 completely (0 GETs on missing g1) and returns only "owl"!
    let res = query_ve_sql(&store, &tables, "SELECT text FROM clips WHERE mos > 4.0").await.unwrap();
    assert_eq!(res[0].num_rows(), 1);
    assert_eq!(res[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "owl");

    // GroupTableProvider projection pushdown: selecting ONLY `text` on g2 never touches a missing `mos` edge!
    let proj_spec = TableSpec {
        schema: full_schema,
        base_cols: vec!["text".into()],
        groups: vec![GroupBinding {
            group: g2,
            del_bitmap: DelBitmap::from_offsets(vec![0]),
            mask_bits: None,
            stats: BTreeMap::new(),
            edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(missing_edge))]),
            seq: 0,
            ext_meta: None,
            row_count: None,
        }],
    };
    let proj_tables = BTreeMap::from([("clips".into(), proj_spec)]);
    let proj_res = query_ve_sql(&store, &proj_tables, "SELECT text FROM clips").await.unwrap();
    assert_eq!(proj_res[0].num_rows(), 1);
    assert_eq!(proj_res[0].column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "owl");
}

#[tokio::test]
async fn sql_time_travel_for_version_as_of_and_dense_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let cat = StoreCatalog::open_memory().await.unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let b1 = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["v1_a", "v1_b"]))])
        .unwrap();
    let (g1, st1) = write_group(&store, &b1).await.unwrap();
    let b2 =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(vec!["v2_only"]))]).unwrap();
    let (g2, st2) = write_group(&store, &b2).await.unwrap();

    let g1_bind = GroupBinding {
        group: g1,
        del_bitmap: DelBitmap::Empty,
        mask_bits: None,
        stats: BTreeMap::from([("text".into(), st1)]),
        edge_overrides: BTreeMap::new(),
        seq: 0,
        ext_meta: None,
        row_count: None,
    };
    let snap: RunSnapshot = BTreeMap::from([("clips".into(), vec![g1_bind])]);
    record_run_snapshot(&store, &cat, "run-1", "proj", serde_json::to_vec(&snap).unwrap(), false, 100)
        .await
        .unwrap();

    // Current table points to g2 ("v2_only"), while FOR VERSION AS OF 'run-1' reads g1 ("v1_a", "v1_b").
    let cur_tables = BTreeMap::from([(
        "clips".into(),
        TableSpec {
            schema: schema.clone(),
            base_cols: vec!["text".into()],
            groups: vec![GroupBinding {
                group: g2,
                del_bitmap: DelBitmap::Empty,
                mask_bits: None,
                stats: BTreeMap::from([("text".into(), st2)]),
                edge_overrides: BTreeMap::new(),
                seq: 0,
                ext_meta: None,
                row_count: None,
            }],
        },
    )]);
    let hist = query_ve_sql_at_version(
        &store,
        &cat,
        &cur_tables,
        "SELECT text FROM clips FOR VERSION AS OF 'run-1'",
    )
    .await
    .unwrap();
    let vals: Vec<&str> = hist
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
            (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(vals, vec!["v1_a", "v1_b"]);

    // <5% dense compaction helper writes a compact dense group for selective masks.
    let big_vals: Vec<String> = (0..100).map(|i| format!("row_{i}")).collect();
    let big = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(big_vals))]).unwrap();
    let mask = ComposedMask::evaluate(None, 100, |i| i == 7 || i == 42);
    assert!(mask.needs_dense_compaction);
    let (dense_g, dense_st) = compact_dense_group(&store, &big, &mask).await.unwrap().unwrap();
    assert_eq!(dense_st.row_count, 2);
    assert_eq!(read_group(&store, dense_g).await.unwrap()[0].num_rows(), 2);
}

#[test]
fn parent_deletions_masks_partial_aggs_partitioned_state_and_bloom_join() {
    let offs = fg_model::edge::ChildEndOffsets::from_counts(&[2, 3, 1, 4]);
    assert_eq!(propagate_parent_deletions(&offs, &[1, 3]), vec![2, 3, 4, 6, 7, 8, 9]);

    let parent = vec![true, false, true, false, false, false, false, false, false, false];
    let mut evaluated = Vec::new();
    let m = ComposedMask::evaluate(Some(&parent), 100, |i| {
        evaluated.push(i);
        i == 2
    });
    assert_eq!(evaluated, vec![0, 2]);
    assert!(m.needs_dense_compaction);

    let mut a = PartialAgg::default();
    for v in [1.0, 2.0, 3.0, 4.0] {
        a.apply_insert(v);
    }
    assert_eq!(a.apply_delete(2.0), AggUpdate::Updated);
    assert_eq!(a.apply_delete(4.0), AggUpdate::NeedsRecompute);
    let mut b = PartialAgg::default();
    b.apply_insert(f64::NAN);
    assert_eq!(b.apply_delete(f64::NAN), AggUpdate::NeedsRecompute);

    // P-bucket Stage-2 PartitionedAggState + HAVING filter.
    let mut state = PartitionedAggState::new(8);
    state.apply_insert("en", 2.0);
    state.apply_insert("en", 4.0);
    state.apply_insert("en", 6.0);
    state.apply_insert("pl", 1.0);
    assert_eq!(state.apply_delete("en", 4.0), AggUpdate::Updated);
    let mut extra = PartialAgg::default();
    extra.apply_insert(10.0);
    state.merge_partial("en", &extra);
    let en = state.get("en").unwrap();
    assert_eq!(en.count, 3);
    assert_eq!(en.avg(), Some(6.0));
    let high = state.having(|agg| agg.avg().is_some_and(|v| v > 5.0));
    assert_eq!(high.len(), 1);
    assert_eq!(high[0].0, "en");

    let d1 = local_pre_dedup(["en", "en", "pl"]);
    let d2 = local_pre_dedup(["pl", "de"]);
    assert_eq!(merge_distinct(&[d1, d2]).len(), 3);

    let g1 = Key::derive(Domain::Group, &[b"g1"]);
    let g2 = Key::derive(Domain::Group, &[b"g2"]);
    let k_alice = Key::derive(Domain::Id, &[b"alice"]);
    let k_bob = Key::derive(Domain::Id, &[b"bob"]);
    let affected =
        left_join_affected_groups(&[(g1, [k_alice].into()), (g2, [k_bob].into())], &[k_bob].into());
    assert_eq!(affected, vec![g2]);
}

#[tokio::test]
async fn sql_functions_dotted_catalogs_and_multibatch_epack_concat() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    // Base group with 2 base columns; we will project only `meta` to exercise read_group_projected.
    let base_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("meta", DataType::Utf8, false),
    ]));
    let base = RecordBatch::try_new(
        base_schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec![r#"{"k":"a"}"#, r#"{"k":"b"}"#, r#"{"k":"c"}"#])),
        ],
    )
    .unwrap();
    let (g, _) = write_group(&store, &base).await.unwrap();

    // Multi-batch IPC payload (2 batches: 2 rows + 1 row = 3 rows) packed into an .epack!
    let score_sc = Arc::new(Schema::new(vec![Field::new("score", DataType::Int64, false)]));
    let s1 =
        RecordBatch::try_new(score_sc.clone(), vec![Arc::new(Int64Array::from(vec![100, 200]))]).unwrap();
    let s2 = RecordBatch::try_new(score_sc.clone(), vec![Arc::new(Int64Array::from(vec![300]))]).unwrap();
    let mut ipc_buf = Vec::new();
    {
        let mut w =
            lance::deps::datafusion::arrow::ipc::writer::FileWriter::try_new(&mut ipc_buf, score_sc.as_ref())
                .unwrap();
        w.write(&s1).unwrap();
        w.write(&s2).unwrap();
        w.finish().unwrap();
    }
    let edge_score = Key::derive(Domain::Edge, &[b"score"]);
    let mut eb = crate::store::EpackBuilder::default();
    eb.add(edge_score, g, &ipc_buf);
    let epack_ref = eb.finish(&store, 1).await.unwrap();

    let full_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("meta", DataType::Utf8, false),
        Field::new("score", DataType::Int64, false),
    ]));
    let spec = TableSpec {
        schema: full_schema,
        base_cols: vec!["id".into(), "meta".into()],
        groups: vec![GroupBinding {
            group: g,
            del_bitmap: DelBitmap::Empty,
            mask_bits: None,
            stats: BTreeMap::new(),
            edge_overrides: BTreeMap::from([(
                "score".into(),
                EdgeSource::Epack { epack_ref, edge: edge_score },
            )]),
            seq: 0,
            ext_meta: None,
            row_count: None,
        }],
    };
    let tables = BTreeMap::from([("proj.ns.items".into(), spec)]);

    // 3-part unquoted dotted catalog + JSON ->> + multi-batch epack concat + IN (subquery) in projection!
    let res = query_ve_sql(
        &store,
        &tables,
        "SELECT meta ->> 'k' AS k, score, score IN (SELECT 200) AS is_200 FROM proj.ns.items ORDER BY score",
    )
    .await
    .unwrap();
    assert_eq!(res[0].num_rows(), 3);
    let ks = res[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    let ss = res[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let is200 = res[0].column(2).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap();
    assert_eq!((ks.value(0), ks.value(1), ks.value(2)), ("a", "b", "c"));
    assert_eq!((ss.value(0), ss.value(1), ss.value(2)), (100, 200, 300));
    assert_eq!((is200.value(0), is200.value(1), is200.value(2)), (false, true, false));
}

#[tokio::test]
async fn count_star_without_stats_and_heterogeneous_multi_group_null_padding() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("a", DataType::Int64, true),
    ]));
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("b", DataType::Utf8, true),
    ]));
    let b1 = RecordBatch::try_new(
        s1,
        vec![Arc::new(StringArray::from(vec!["r1", "r2"])), Arc::new(Int64Array::from(vec![10, 20]))],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        s2,
        vec![Arc::new(StringArray::from(vec!["r3"])), Arc::new(StringArray::from(vec!["hi"]))],
    )
    .unwrap();
    let (g1, _) = write_group(&store, &b1).await.unwrap();
    let (g2, _) = write_group(&store, &b2).await.unwrap();
    let full = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]));
    let mk = |g| GroupBinding {
        group: g,
        del_bitmap: DelBitmap::Empty,
        mask_bits: None,
        stats: BTreeMap::new(),
        edge_overrides: BTreeMap::new(),
        seq: 0,
        ext_meta: None,
        row_count: None,
    };
    let spec = TableSpec {
        schema: full,
        base_cols: vec!["id".into(), "a".into(), "b".into()],
        groups: vec![mk(g1), mk(g2)],
    };
    let tables = BTreeMap::from([("mixed".into(), spec)]);
    let cnt = query_ve_sql(&store, &tables, "SELECT count(*) AS n FROM mixed").await.unwrap();
    assert_eq!(cnt[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 3);
    let rows = query_ve_sql(&store, &tables, "SELECT id, a, b FROM mixed ORDER BY id").await.unwrap();
    assert_eq!(rows[0].num_rows(), 3);
    let a = rows[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let b = rows[0].column(2).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!((a.value(0), a.value(1), a.is_null(2)), (10, 20, true));
    assert_eq!((b.is_null(0), b.is_null(1), b.value(2)), (true, true, "hi"));
}

#[tokio::test]
async fn sparse_edge_with_failed_rows_aligns_by_rowaddr_and_null_pads() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();
    let base_sc = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
    ]));
    let base_b = RecordBatch::try_new(
        base_sc,
        vec![
            Arc::new(StringArray::from(vec!["r0", "r1", "r2", "r3"])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    )
    .unwrap();
    let (g, _) = write_group(&store, &base_b).await.unwrap();
    let eh = Key::derive(Domain::Op, &[b"sparse-html"]);
    // Simulate 2 of 4 rows failing: edge file only contains offsets 0 and 3 with `_rowaddr`
    let edge_sc = Arc::new(Schema::new(vec![
        Field::new("_rowaddr", DataType::UInt64, false),
        Field::new("html", DataType::Utf8, true),
    ]));
    let edge_b = RecordBatch::try_new(
        edge_sc,
        vec![
            Arc::new(arrow_array::UInt64Array::from(vec![7u64 << 32, (7u64 << 32) | 3])),
            Arc::new(StringArray::from(vec!["<p>zero</p>", "<p>three</p>"])),
        ],
    )
    .unwrap();
    write_edge(&store, eh, g, &edge_b).await.unwrap();
    let spec = TableSpec {
        schema: Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8, false),
            Field::new("x", DataType::Int64, false),
            Field::new("html", DataType::Utf8, true),
        ])),
        base_cols: vec!["_id".into(), "x".into()],
        groups: vec![GroupBinding {
            group: g,
            del_bitmap: DelBitmap::Empty,
            mask_bits: None,
            stats: BTreeMap::new(),
            edge_overrides: BTreeMap::from([("html".into(), EdgeSource::EdgeFile(eh))]),
            seq: 0,
            ext_meta: None,
            row_count: None,
        }],
    };
    let tables = BTreeMap::from([("stories".into(), spec)]);
    let out = query_ve_sql(&store, &tables, "SELECT _id, html FROM stories ORDER BY _id").await.unwrap();
    assert_eq!(out[0].num_rows(), 4);
    let h = out[0].column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        (h.value(0), h.is_null(1), h.is_null(2), h.value(3)),
        ("<p>zero</p>", true, true, "<p>three</p>")
    );
}
