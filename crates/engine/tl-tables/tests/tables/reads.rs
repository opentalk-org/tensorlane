use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int64Type};
use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Float64Array, RecordBatch};
use futures_util::StreamExt;
use std::sync::Arc;
use tl_graph::{PersistMode, TypeSpec};
use tl_objects::ObjectRouter;
use tl_tables::{EditOp, OverlayRequest, Replacement, ScanRequest, TableDiffSummary, TableStore, Tables};
use tl_types::TableRoot;

use crate::support::*;

#[tokio::test(flavor = "multi_thread")]
async fn small_table_takes_one_put_and_one_get() {
    let Fixture { objects, store, .. } = &fixture(64 << 20);
    let schema = schema(&[("a", TypeSpec::Int), ("b", TypeSpec::Str)]);
    let rows = batch(&schema, vec![ints(0..1000), texts((0..1000).map(|i| format!("row {i}")))]);
    objects.take();
    let table = store.write_table(write(&schema, vec![rows.clone()])).await.unwrap();
    assert_eq!(objects.take().puts, 1);
    assert!(table.inline_manifest.as_ref().is_some_and(|m| m.len() <= 4096) && table.row_tree_root.is_none());
    assert!(objects.keys("manifests/").await.is_empty());

    let req = || request(&table, &schema);
    let disk = store.scan_persisted(req(), PersistMode::Disk).await.unwrap().next().await.unwrap().unwrap();
    assert_eq!(disk.columns(), rows.columns());
    assert_eq!((objects.take().gets, table.rows), (1, 1000));
    assert_eq!(read(store, req()).await.columns(), rows.columns());
    assert_eq!(objects.take(), Requests::default(), "a warm read stays in the slab");
    store.scan_persisted(req(), PersistMode::Ephemeral).await.unwrap().next().await.unwrap().unwrap();
    assert_eq!(objects.take().gets, 1, "temporary tables bypass the slab");
}

#[tokio::test(flavor = "multi_thread")]
async fn projection_reads_only_its_columns() {
    let Fixture { objects, store, .. } = &fixture(0);
    let names: Vec<_> = (0..50).map(|i| format!("c{i}")).collect();
    let schema = schema(&names.iter().map(|name| (name.as_str(), TypeSpec::Int)).collect::<Vec<_>>());
    // Noise keeps every chunk near 1 MiB, so that ranges of other columns are never worth reading along.
    let column = |i: u64| {
        let data = noise(i, 150_000 * 8);
        ints(data.as_chunks::<8>().0.iter().map(|value| i64::from_le_bytes(*value)))
    };
    let whole = batch(&schema, (0..50).map(column).collect());
    let table = store.write_table(write(&schema, vec![whole.clone()])).await.unwrap();
    assert!(table.inline_manifest.is_none() && table.col_tree_roots.len() == 50);
    objects.take();
    let picks = vec![40, 7];
    let read_two = read(store, ScanRequest { projection: Some(picks), ..request(&table, &schema) }).await;
    assert_eq!(read_two.columns(), [whole.column(40).clone(), whole.column(7).clone()]);
    let Requests { gets, bytes, .. } = objects.take();
    assert_eq!(objects.keys("packs/").await.len(), 2);
    // The root pages of all three indexes together, and the two columns apart in both packs.
    assert_eq!(gets, 1 + 2 * 2);
    let data = 2 * 150_000 * 8;
    assert!((data..data + (64 << 10)).contains(&bytes), "read {bytes} bytes for {data}");
    let view = store.project(&table, &[40, 7]).await.unwrap();
    assert_eq!(objects.take(), Requests::default());
    let picked = [schema[40].clone(), schema[7].clone()].to_vec();
    assert_eq!(read(store, request(&view, &picked)).await, read_two);
    assert!(store.project(&table, &[50]).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn row_ranges_filters_and_counts() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = schema(&[("a", TypeSpec::Int)]);
    let table =
        store.write_table(write(&schema, vec![batch(&schema, vec![ints(0..200_000)])])).await.unwrap();
    let values = |batch: &RecordBatch| batch.column(0).as_primitive::<Int64Type>().values().to_vec();
    for range in [0..1, 65_535..65_537, 70_000..199_999, 199_999..300_000] {
        let req = ScanRequest { row_range: Some(range.clone()), ..request(&table, &schema) };
        let expected: Vec<_> = (range.start as i64..range.end.min(200_000) as i64).collect();
        assert_eq!(values(&read(store, req).await), expected);
    }
    let req = ScanRequest { row_range: Some(200_000..200_001), ..request(&table, &schema) };
    assert!(collect(store, req).await.is_empty());

    objects.take();
    let count = ScanRequest { projection: Some(vec![]), ..request(&table, &schema) };
    let count: usize = collect(store, count).await.iter().map(RecordBatch::num_rows).sum();
    assert_eq!((count, objects.take().gets), (200_000, 0), "counting reads no data");
    let hint = |sql: &str| ScanRequest { filter_hint: Some(sql.into()), ..request(&table, &schema) };
    let hinted = read(store, hint("a = 70000")).await;
    assert_eq!(values(&hinted), (65_536..131_072).collect::<Vec<_>>());
    assert!(collect(store, hint("a < 0")).await.is_empty());
    assert_eq!(read(store, hint("some_function(a)")).await.num_rows(), 200_000);
}

#[tokio::test(flavor = "multi_thread")]
async fn tensors_and_empty_tables() {
    let Fixture { store, .. } = &fixture(0);
    let tensor = TypeSpec::Tensor(vec!["f32".into(), "4".into(), "8".into()]);
    let schema = schema(&[("x", tensor)]);
    let values = Float32Array::from_iter_values((0..32_000).map(|i| i as f32));
    let item = Arc::new(arrow_schema::Field::new("item", arrow_schema::DataType::Float32, false));
    let tensors: ArrayRef = Arc::new(FixedSizeListArray::new(item, 32, Arc::new(values), None));
    let table = store.write_table(write(&schema, vec![batch(&schema, vec![tensors.clone()])])).await.unwrap();
    let read_back = read(store, request(&table, &schema)).await;
    let floats =
        |a: &ArrayRef| a.as_fixed_size_list().values().as_primitive::<Float32Type>().values().to_vec();
    assert_eq!(floats(read_back.column(0)), floats(&tensors));

    let empty = store.write_table(write(&schema, vec![])).await.unwrap();
    assert!(collect(store, request(&empty, &schema)).await.is_empty());
    assert!(collect(store, request(&TableRoot::default(), &schema)).await.is_empty());
    assert_eq!(store.project(&empty, &[0]).await.unwrap(), empty);
    let wrong = batch(&crate::support::schema(&[("y", TypeSpec::Int)]), vec![ints(0..1)]);
    assert!(store.write_table(write(&schema, vec![wrong])).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_that_do_not_exist_are_an_empty_answer() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    for count in [10, 70_000] {
        let table = store.write_table(write(&schema, vec![rows(0..count, "a")])).await.unwrap();
        let end = count as u64;
        for range in [0..0, 5..5, std::ops::Range { start: 7, end: 3 }, end..end + 1, end + 9..u64::MAX] {
            let req = ScanRequest { row_range: Some(range.clone()), ..request(&table, &schema) };
            assert!(collect(store, req).await.is_empty(), "{range:?} of {count}");
        }
        let req = ScanRequest { row_range: Some(end - 1..u64::MAX), ..request(&table, &schema) };
        assert_eq!(read(store, req).await.num_rows(), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn wide_tables_take_two_puts_and_no_manifest_reads() {
    let Fixture { objects, store, .. } = &fixture(64 << 20);
    let names: Vec<_> = (0..50).map(|i| format!("c{i}")).collect();
    let schema = schema(&names.iter().map(|name| (name.as_str(), TypeSpec::Int)).collect::<Vec<_>>());
    let whole = batch(&schema, (0..50).map(|i| ints(i..i + 100)).collect());
    objects.take();
    let table = store.write_table(write(&schema, vec![whole.clone()])).await.unwrap();
    assert!(table.inline_manifest.is_none() && table.col_tree_roots.len() == 50);
    assert_eq!(objects.take().puts, 2, "one pack and one manifest file");
    let grown = store.edit_table(&table, &schema, &[EditOp::Append(whole.clone())]).await.unwrap();
    assert_eq!(objects.take(), Requests { puts: 2, ..Requests::default() });
    assert_eq!(read(store, request(&grown, &schema)).await.num_rows(), 200);
    assert_eq!(objects.take().gets, 2, "one for each pack: this node wrote the manifests");

    // Another node reads all fifty indexes at once.
    let other = tempfile::tempdir().unwrap();
    let store = tables(&other, &ObjectRouter::new(objects.clone()), objects.clone(), 0);
    assert_eq!(read(&store, request(&table, &schema)).await, whole);
    assert_eq!(objects.take().gets, 2, "the manifest file and the pack");
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_that_outgrow_the_commit_move_to_trees() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = schema(&[("a", TypeSpec::Int)]);
    let rows = batch(&schema, vec![ints(0..10)]);
    let table = store.write_table(write(&schema, vec![rows.clone()])).await.unwrap();
    objects.take();
    let small = store.project(&table, &[0, 0]).await.unwrap();
    assert!(small.inline_manifest.is_some() && objects.take() == Requests::default());
    let wide = store.project(&table, &[0; 60]).await.unwrap();
    assert!(wide.inline_manifest.is_none() && wide.col_tree_roots.len() == 60);
    let names: Vec<_> = (0..60).map(|i| format!("c{i}")).collect();
    let columns =
        crate::support::schema(&names.iter().map(|n| (n.as_str(), TypeSpec::Int)).collect::<Vec<_>>());
    let cells = read(store, request(&wide, &columns)).await;
    assert!((wide.rows, cells.num_columns()) == (10, 60) && cells.column(59) == rows.column(0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filter_finds_negative_zero() {
    let Fixture { store, .. } = &fixture(0);
    let schema = schema(&[("x", TypeSpec::Float)]);
    let zeros: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, -0.0]));
    let table = store.write_table(write(&schema, vec![batch(&schema, vec![zeros])])).await.unwrap();
    // Arrow tells the zeros apart, so a hint that drops them would lose rows.
    for hint in ["x <> 0.0", "x < 0.0", "x <= 0.0"] {
        let req = ScanRequest { filter_hint: Some(hint.into()), ..request(&table, &schema) };
        assert_eq!(collect(store, req).await.len(), 1, "{hint}");
    }
}

/// A root as a commit names it that has the table's store as its second origin.
fn upstream(root: &TableRoot) -> TableRoot {
    let mut root = root.clone();
    let trees = [&mut root.row_tree_root, &mut root.key_tree_root, &mut root.refresh_base_root];
    let trees = trees.into_iter().flatten().chain(root.col_tree_roots.values_mut());
    trees.chain(root.blob_refs_roots.values_mut()).for_each(|tree| tree.origin_idx = 1);
    root
}

#[tokio::test(flavor = "multi_thread")]
async fn versions_in_other_stores_compare_like_local_ones() {
    let Fixture { dir, objects, store } = &fixture(0);
    let far = Counted::open(dir, "far");
    let remote = ObjectRouter::origin_id("file://far");
    let mut router = ObjectRouter::new(objects.clone());
    router.register(remote, far.clone());
    let both = &tables(dir, &router, objects.clone(), 0).with_origins(&[0, remote]);
    let (far_dir, far_router) = (tempfile::tempdir().unwrap(), ObjectRouter::new(far.clone()));
    let there = &tables(&far_dir, &far_router, far.clone(), 0);

    let schema = keyed();
    let make = async |store: &TableStore, text: &str| {
        let base = store.write_table(write(&schema, vec![rows(0..70_000, "a")])).await.unwrap();
        let only_text = batch(&schema[1..].to_vec(), vec![texts([text])]);
        let change = Replacement { block: 1, start_row: 0, columns: vec![1], rows: only_text };
        let slices = store.write_overlays("main", &base, &schema, vec![change]).await.unwrap();
        let req = OverlayRequest { base: base.clone(), slices, keep_refresh_base: true };
        (base, store.apply_overlay(req).await.unwrap())
    };
    let ((here, shown_here), (base, shown)) = (make(store, "x").await, make(there, "x").await);
    let (_, other) = make(there, "y").await;
    let ops = [
        EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["0".into()] },
        EditOp::Append(rows([-1], "b")),
    ];
    let edited = there.edit_table(&base, &schema, &ops).await.unwrap();
    let text =
        TableDiffSummary { redrawn_blocks: 1, changed_columns: vec![1], ..TableDiffSummary::default() };
    let same = TableDiffSummary::default();
    let whole = TableDiffSummary {
        added_blocks: 1,
        added_rows: 1,
        removed_rows: 1,
        changed_columns: vec![0, 1],
        ..same.clone()
    };
    for (left, right, expected) in [
        (upstream(&base), upstream(&base), &same),
        (upstream(&base), upstream(&edited), &whole),
        (here.clone(), upstream(&base), &same),
        (here.clone(), upstream(&edited), &whole),
        // Only the side that has an overlay knows the tags of its chunks.
        (here.clone(), upstream(&shown), &text),
        (upstream(&shown), here, &text),
        (shown_here.clone(), upstream(&base), &text),
        (shown_here, upstream(&other), &text),
    ] {
        assert_eq!(both.diff_tables(&left, &right).await.unwrap(), *expected);
    }
}
