use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use tl_graph::TypeSpec;
use tl_tables::{EditOp, ScanRequest, Tables, WriteRequest};
use tl_types::TableRoot;

use crate::support::*;

fn upsert(batch: RecordBatch) -> EditOp {
    EditOp::Upsert { key_col: "id".into(), batch }
}

fn delete(keys: impl IntoIterator<Item = i64>) -> EditOp {
    EditOp::DeleteKeys { key_col: "id".into(), keys: keys.into_iter().map(|key| key.to_string()).collect() }
}

fn expected(parts: &[(&str, Vec<i64>)]) -> Vec<(i64, String)> {
    parts
        .iter()
        .flat_map(|(version, ids)| ids.iter().map(move |id| (*id, format!("{version}{id}"))))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn small_tables_stay_inline_through_edits() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = keyed();
    let base = store.write_table(write(&schema, vec![rows(0..10, "a")])).await.unwrap();
    assert!(base.inline_manifest.is_some());
    let ops = [
        EditOp::Append(rows(10..12, "b")),
        EditOp::Append(rows(12..13, "b")),
        upsert(rows([3, 20, 3], "c")),
        delete([0, 11, 99]),
    ];
    objects.take();
    let edited = store.edit_table(&base, &schema, &ops).await.unwrap();
    assert_eq!(objects.take().puts, 3, "a pack for the appends, one for the changes and one for the new row");
    let rows_now = expected(&[
        ("a", vec![1, 2]),
        ("c", vec![3]),
        ("a", (4..10).collect()),
        ("b", vec![10, 12]),
        ("c", vec![20]),
    ]);
    assert_eq!(pairs(store, &edited).await, rows_now);
    assert_eq!((edited.rows, base.rows), (12, 10));
    assert_eq!(pairs(store, &base).await.len(), 10, "the old version is untouched");
    let diff = store.diff_tables(&base, &edited).await.unwrap();
    assert_eq!((diff.added_blocks, diff.removed_blocks, diff.changed_columns), (2, 0, vec![0, 1]));
    assert_eq!(diff.redrawn_blocks, 1);

    let emptied = store.edit_table(&edited, &schema, &[delete(0..30)]).await.unwrap();
    assert_eq!((emptied.rows, pairs(store, &emptied).await.len()), (0, 0));
    assert_eq!(store.diff_tables(&edited, &emptied).await.unwrap().removed_blocks, 3);
    let again = store.edit_table(&emptied, &schema, &[EditOp::Append(rows([5], "d"))]).await.unwrap();
    assert_eq!(pairs(store, &again).await, expected(&[("d", vec![5])]));
    let first = store.edit_table(&TableRoot::default(), &schema, &[upsert(rows([1], "n"))]).await.unwrap();
    assert_eq!(pairs(store, &first).await, expected(&[("n", vec![1])]));
    assert_eq!(store.edit_table(&base, &schema, &[]).await.unwrap(), base);
}

#[tokio::test(flavor = "multi_thread")]
async fn large_tables_mask_rows_and_reuse_old_blocks() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = keyed();
    let base = store.write_table(write(&schema, vec![rows(0..140_000, "a")])).await.unwrap();
    assert!(base.inline_manifest.is_none() && base.key_tree_root.is_some());
    objects.take();
    // The first block keeps 2% of its rows and the second one all but three.
    let gone: Vec<_> = (0..65_536).filter(|id| id % 50 != 0).chain([65_536, 70_000, 131_071]).collect();
    let deleted = store.edit_table(&base, &schema, &[delete(gone.clone())]).await.unwrap();
    assert_eq!(deleted.rows, 140_000 - gone.len() as u64);
    assert_eq!(deleted.col_tree_roots, base.col_tree_roots, "no column index changes");
    assert_eq!(objects.keys("packs/").await.len(), 1);
    let gone: std::collections::HashSet<_> = gone.into_iter().collect();
    let left: Vec<_> = (0..140_000).filter(|id| !gone.contains(id)).collect();
    assert_eq!(pairs(store, &deleted).await, expected(&[("a", left.clone())]));
    // Positions count visible rows.
    for start in [0, 1310, 1311, 60_000, deleted.rows - 1] {
        let req = ScanRequest {
            row_range: Some(start..start + 1),
            projection: Some(vec![0]),
            ..request(&deleted, &schema)
        };
        let row = read(store, req).await;
        assert_eq!(row.column(0).as_ref(), ints([left[start as usize]]).as_ref(), "row {start}");
    }
    let diff = store.diff_tables(&base, &deleted).await.unwrap();
    assert_eq!((diff.added_blocks, diff.removed_blocks), (0, 0));

    let replaced =
        store.edit_table(&deleted, &schema, &[upsert(rows([50, 51, 140_000], "b"))]).await.unwrap();
    assert_eq!(replaced.rows, deleted.rows + 2);
    let now = pairs(store, &replaced).await;
    assert_eq!(now[..2], expected(&[("a", vec![0]), ("b", vec![50])]), "a known row keeps its place");
    assert_eq!(now[now.len() - 2..], expected(&[("b", vec![51, 140_000])]));
    assert_eq!(now.iter().filter(|(id, _)| *id == 50).count(), 1);
    let diff = store.diff_tables(&deleted, &replaced).await.unwrap();
    assert_eq!((diff.added_blocks, diff.redrawn_blocks), (1, 1));
    assert_eq!(store.diff_tables(&replaced, &replaced).await.unwrap(), Default::default());
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_are_unique_and_checked() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    let base = store.write_table(write(&schema, vec![rows(0..5, "a")])).await.unwrap();
    assert!(store.write_table(write(&schema, vec![rows([1, 1], "a")])).await.is_err());
    let edit = async |op: EditOp| store.edit_table(&base, &schema, &[op]).await;
    assert!(edit(EditOp::Append(rows([4], "b"))).await.is_err(), "the key exists");
    assert!(edit(EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["x".into()] }).await.is_err());
    assert!(edit(EditOp::DeleteKeys { key_col: "text".into(), keys: vec!["a1".into()] }).await.is_err());
    assert!(edit(EditOp::DeleteKeys { key_col: "none".into(), keys: vec![] }).await.is_err());

    // Without a declared key, rows are found by reading the column, and duplicates become one.
    let free = crate::support::schema(&[("id", TypeSpec::Int), ("text", TypeSpec::Str)]);
    let base = store.write_table(write(&free, vec![rows([1, 2, 1, 3], "a")])).await.unwrap();
    let ops =
        [upsert(rows([1], "b")), EditOp::DeleteKeys { key_col: "text".into(), keys: vec!["a3".into()] }];
    let edited = store.edit_table(&base, &free, &ops).await.unwrap();
    assert_eq!((pairs(store, &edited).await, edited.rows), (expected(&[("b", vec![1]), ("a", vec![2])]), 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn later_edits_see_rows_that_are_still_being_stored() {
    let Fixture { objects, store, .. } = &fixture(0);
    let free = schema(&[("id", TypeSpec::Int), ("text", TypeSpec::Str)]);
    for (schema, count) in [(keyed(), 10), (free.clone(), 10), (keyed(), 70_000), (free, 70_000)] {
        let base = store.write_table(write(&schema, vec![rows(0..count, "a")])).await.unwrap();
        // Uploads take a while, so nothing may be read back before they are done.
        objects.set_latency(5);
        let new = count..count + 4;
        let ops = [
            EditOp::Append(rows(new, "b")),
            delete([0, count]),
            upsert(rows([count + 1, 1], "c")),
            delete([count + 1]),
            EditOp::Append(rows([count, count + 1], "d")),
            upsert(rows([count], "e")),
        ];
        let edited = store.edit_table(&base, &schema, &ops).await.unwrap();
        objects.set_latency(0);
        let mut expected = expected(&[
            ("a", (2..count).collect()),
            ("b", vec![count + 2, count + 3]),
            ("c", vec![1]),
            ("d", vec![count + 1]),
            ("e", vec![count]),
        ]);
        let mut now = pairs(store, &edited).await;
        assert_eq!((edited.rows, now.len()), (expected.len() as u64, expected.len()));
        now.sort_unstable();
        expected.sort_unstable();
        assert_eq!(now, expected);
        // Only blocks with rows are left, and a key index still finds all of them.
        let all = store.edit_table(&edited, &schema, &[delete(0..count + 4)]).await.unwrap();
        assert_eq!(all.rows, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_keep_their_scope_without_rows() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = keyed();
    let team = |batches| WriteRequest { scope: "team".into(), ..write(&schema, batches) };
    let empty = store.write_table(team(vec![])).await.unwrap();
    let full = store.write_table(team(vec![rows(0..5, "a")])).await.unwrap();
    objects.take();
    let emptied = store.edit_table(&full, &schema, &[delete(0..5)]).await.unwrap();
    assert_eq!(objects.take(), Requests::default(), "the manifest answers everything");
    for table in [&empty, &emptied] {
        let grown = store.edit_table(table, &schema, &[EditOp::Append(rows([7], "b"))]).await.unwrap();
        assert_eq!(objects.take(), Requests { puts: 1, ..Requests::default() });
        assert_eq!(pairs(store, &grown).await, expected(&[("b", vec![7])]));
        objects.take();
    }
    let packs = objects.keys("packs/").await;
    assert!(packs.len() == 3 && packs.iter().all(|key| key.starts_with("packs/team/")), "{packs:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn nan_is_no_primary_key() {
    let Fixture { store, .. } = &fixture(0);
    let mut schema = schema(&[("x", TypeSpec::Float)]);
    schema[0].key = true;
    let floats = |values: &[f64]| {
        batch(&schema, vec![std::sync::Arc::new(Float64Array::from(values.to_vec())) as ArrayRef])
    };
    assert!(store.write_table(write(&schema, vec![floats(&[1.0, f64::NAN])])).await.is_err());
    let base = store.write_table(write(&schema, vec![floats(&[1.0, -0.0])])).await.unwrap();
    let edit = async |op| store.edit_table(&base, &schema, &[op]).await;
    let key_col = || "x".to_owned();
    assert!(edit(EditOp::Append(floats(&[f64::NAN]))).await.is_err());
    assert!(edit(EditOp::Upsert { key_col: key_col(), batch: floats(&[-f64::NAN]) }).await.is_err());
    assert!(edit(EditOp::DeleteKeys { key_col: key_col(), keys: vec!["NaN".into()] }).await.is_err());
    let left = edit(EditOp::DeleteKeys { key_col: key_col(), keys: vec!["0".into()] }).await.unwrap();
    assert_eq!(left.rows, 1, "both zeros are one key");
}

#[tokio::test(flavor = "multi_thread")]
async fn projections_keep_the_key_index_with_its_column() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    let swapped = vec![schema[1].clone(), schema[0].clone()];
    for count in [10, 70_000] {
        let table = store.write_table(write(&schema, vec![rows(0..count, "a")])).await.unwrap();
        let text = store.project(&table, &[1]).await.unwrap();
        let more = EditOp::Append(batch(&swapped[..1].to_vec(), vec![texts(["new"])]));
        let grown = store.edit_table(&text, &swapped[..1], &[more]).await.unwrap();
        assert_eq!(grown.rows as i64, count + 1, "text has no key");

        let view = store.project(&table, &[1, 0]).await.unwrap();
        let row = |id| batch(&swapped, vec![texts(["new"]), ints([id])]);
        let repeated = store.edit_table(&view, &swapped, &[EditOp::Append(row(3))]).await;
        assert!(repeated.is_err(), "the key exists");
        let edited = store.edit_table(&view, &swapped, &[upsert(row(3)), delete([4])]).await.unwrap();
        assert_eq!(edited.rows as i64, count - 1);
        let back = store.project(&edited, &[1, 0]).await.unwrap();
        assert_eq!(pairs(store, &back).await[3], (3, "new".into()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_keep_their_ids_when_others_go() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    let context = |name: &str| tl_tables::WriteContext { writer_lineage: name.into(), ..Default::default() };
    let base =
        store.write_table_with(write(&schema, vec![rows(0..70_000, "a")]), &context("a")).await.unwrap();
    let run = |end, row_id| tl_tables::RowRun { end, row_id };
    let index = store.row_index(&base).await.unwrap();
    assert_eq!((index.runs, index.writers), (vec![run(70_000, 0)], vec![(70_000, "a".to_owned())]));
    let ops = [delete([0, 5, 6]), upsert(rows([70_001], "b"))];
    let edited = store.edit_table_with(&base, &schema, &ops, &context("b")).await.unwrap();
    let index = store.row_index(&edited).await.unwrap();
    assert_eq!(index.runs, [run(4, 1), run(69_998, 7)]);
    assert_eq!(index.writers, [(69_997, "a".to_owned()), (69_998, "b".to_owned())]);
    let roots = |table| tl_tables::column_roots(table, 2).unwrap();
    assert!(roots(&base).iter().zip(roots(&edited)).all(|(before, after)| *before != after));
    assert_eq!(store.row_index(&TableRoot::default()).await.unwrap(), Default::default());
}
