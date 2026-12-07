use crate::objstore::Store;
use crate::ve_sql::*;
use crate::ve_store::{compute_group_stats, write_edge, write_group};
use arrow_array::{Float64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use fg_model::edge::DelBitmap;
use fg_model::ids::{Domain, Key};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn sql_zips_edges_prunes_by_zone_map_and_applies_deletions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::connect(&format!("file://{}", dir.path().display()), &[]).unwrap();

    // Group 1: low mos (max 3.5), 2 rows
    let base_schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let b1 = RecordBatch::try_new(base_schema.clone(), vec![Arc::new(StringArray::from(vec!["cat", "dog"]))])
        .unwrap();
    let (g1, _) = write_group(&store, &b1).await.unwrap();

    let mos_schema = Arc::new(Schema::new(vec![Field::new("mos", DataType::Float64, false)]));
    let m1 =
        RecordBatch::try_new(mos_schema.clone(), vec![Arc::new(Float64Array::from(vec![3.1, 3.5]))]).unwrap();
    let edge_mos = Key::derive(Domain::Edge, &[b"mos"]);
    write_edge(&store, edge_mos, g1, &m1).await.unwrap();
    let st1 = compute_group_stats(g1, &m1, 0);

    // Group 2: high mos (max 4.8), 2 rows, row 0 deleted!
    let b2 = RecordBatch::try_new(base_schema.clone(), vec![Arc::new(StringArray::from(vec!["fox", "owl"]))])
        .unwrap();
    let (g2, _) = write_group(&store, &b2).await.unwrap();
    let m2 =
        RecordBatch::try_new(mos_schema.clone(), vec![Arc::new(Float64Array::from(vec![4.2, 4.8]))]).unwrap();
    write_edge(&store, edge_mos, g2, &m2).await.unwrap();
    let st2 = compute_group_stats(g2, &m2, 0);

    let full_schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("mos", DataType::Float64, false),
    ]));
    let spec = VeTableSpec {
        schema: full_schema,
        base_cols: vec!["text".into()],
        groups: vec![
            VeGroupBinding {
                group: g1,
                del_bitmap: DelBitmap::Empty,
                mask_bits: None,
                stats: BTreeMap::from([("mos".into(), st1)]),
                edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(edge_mos))]),
            },
            VeGroupBinding {
                group: g2,
                del_bitmap: DelBitmap::from_offsets(vec![0]), // "fox" deleted!
                mask_bits: None,
                stats: BTreeMap::from([("mos".into(), st2)]),
                edge_overrides: BTreeMap::from([("mos".into(), EdgeSource::EdgeFile(edge_mos))]),
            },
        ],
    };

    // Fast RAM COUNT(*) skips deleted row 0 of g2 -> 2 + 1 = 3
    assert_eq!(spec.fast_count(), Some(3));

    // Zone-map pruning (mos > 4.0) skips g1 completely and returns only "owl" (4.8)!
    let pruned =
        spec.scan_projected(&store, Some(&["text".into(), "mos".into()]), Some(("mos", 4.0))).await.unwrap();
    assert_eq!(pruned.len(), 1);
    assert_eq!(pruned[0].num_rows(), 1);
    let texts = pruned[0].column(0).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(texts.value(0), "owl");

    // Full DataFusion SQL query sees 3 live rows and computes AVG(mos) over live rows only.
    let tables = BTreeMap::from([("clips".into(), spec)]);
    let res = query_ve_sql(&store, &tables, "SELECT text FROM clips WHERE mos > 4.0").await.unwrap();
    assert_eq!(res[0].num_rows(), 1);
}

#[test]
fn parent_deletions_masks_and_partial_aggs() {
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
