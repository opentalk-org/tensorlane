use arrow_array::{ArrayRef, Int64Array};
use tl_graph::TypeSpec;
use tl_tables::{EditOp, OverlayRequest, Replacement, ScanRequest, TableDiffSummary, Tables};
use tl_types::OverlaySlice;

use crate::support::*;

fn replace(block: u64, start_row: u64, texts_now: &[&str]) -> Replacement {
    let only_text = schema(&[("text", TypeSpec::Str)]);
    Replacement { block, start_row, columns: vec![1], rows: batch(&only_text, vec![texts(texts_now)]) }
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_show_and_roll_back() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = keyed();
    for count in [10, 140_000] {
        let base = store.write_table(write(&schema, vec![rows(0..count, "a")])).await.unwrap();
        let changes = vec![replace(0, 2, &["x", "y", "z"]), replace(0, 4, &["~last"])];
        objects.take();
        let slices = store.write_overlays("main", &base, &schema, changes).await.unwrap();
        assert_eq!(objects.take().puts, 1);
        let req = OverlayRequest { base: base.clone(), slices, keep_refresh_base: true };
        let shown = store.apply_overlay(req).await.unwrap();
        let before = pairs(store, &base).await;
        let mut expected = before.clone();
        for (row, text) in [(2, "x"), (3, "y"), (4, "~last")] {
            expected[row].1 = text.into();
        }
        assert_eq!((pairs(store, &shown).await, shown.rows), (expected.clone(), base.rows));
        let changed =
            TableDiffSummary { redrawn_blocks: 1, changed_columns: vec![1], ..TableDiffSummary::default() };
        assert_eq!(store.diff_tables(&base, &shown).await.unwrap(), changed);
        // Statistics cover the new values, and overlays follow a reordered view.
        let filter_hint = Some("text >= '~'".to_owned());
        let hinted = ScanRequest { filter_hint, ..request(&shown, &schema) };
        assert_eq!(collect(store, hinted).await.len(), 1);
        let view = store.project(&shown, &[1]).await.unwrap();
        let cells =
            read(store, ScanRequest { row_range: Some(4..5), ..request(&view, &schema[1..].to_vec()) }).await;
        assert_eq!(cells.column(0).as_ref(), texts(["~last"]).as_ref());

        // Show two base rows again below a second set of overlays, then all of them.
        let slice = OverlaySlice {
            base_block: 0,
            start_row: 3,
            len: 2,
            rows: Default::default(),
            replacement: None,
            columns: vec![],
        };
        let req = OverlayRequest { base: shown.clone(), slices: vec![slice], keep_refresh_base: true };
        let partly = store.apply_overlay(req).await.unwrap();
        expected[3..5].clone_from_slice(&before[3..5]);
        assert_eq!(pairs(store, &partly).await, expected);
        assert_eq!(partly.refresh_base_root, shown.refresh_base_root, "the first base is kept");
        objects.take();
        let restored = store.rollback_overlay(&partly).unwrap();
        assert_eq!(objects.take(), Requests::default());
        assert_eq!(pairs(store, &restored).await, before);
        assert_eq!(store.diff_tables(&base, &restored).await.unwrap(), TableDiffSummary::default());
        assert!(store.rollback_overlay(&restored).is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn overlays_are_checked_and_survive_edits() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    let base = store.write_table(write(&schema, vec![rows(0..10, "a")])).await.unwrap();
    let key = Replacement {
        columns: vec![0],
        rows: batch(&crate::support::schema(&[("id", TypeSpec::Int)]), vec![ints([7])]),
        ..replace(0, 0, &["x"])
    };
    assert!(store.write_overlays("main", &base, &schema, vec![key]).await.is_err(), "keys need an upsert");
    assert!(store.write_overlays("main", &base, &schema, vec![replace(3, 0, &["x"])]).await.is_err());
    let slices = store.write_overlays("main", &base, &schema, vec![replace(0, 9, &["x"])]).await.unwrap();
    let apply =
        |slices| store.apply_overlay(OverlayRequest { base: base.clone(), slices, keep_refresh_base: false });
    let mut outside = slices.clone();
    outside[0].start_row = 10;
    assert!(apply(outside).await.is_err());
    let mut longer = slices.clone();
    (longer[0].start_row, longer[0].len) = (0, 2);
    assert!(apply(longer).await.is_err());
    let shown = apply(slices).await.unwrap();
    assert!(shown.refresh_base_root.is_none() && shown.inline_manifest.is_some());
    let ops = [
        EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["8".into()] },
        EditOp::Append(rows([10], "b")),
    ];
    let edited = store.edit_table(&shown, &schema, &ops).await.unwrap();
    assert_eq!(pairs(store, &edited).await[7..], [(7, "a7".into()), (9, "x".into()), (10, "b10".into())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn edits_end_the_chance_to_roll_back() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed();
    for count in [10, 140_000] {
        let base = store.write_table(write(&schema, vec![rows(0..count, "a")])).await.unwrap();
        let slices = store.write_overlays("main", &base, &schema, vec![replace(0, 2, &["x"])]).await.unwrap();
        let req = OverlayRequest { base, slices, keep_refresh_base: true };
        let shown = store.apply_overlay(req).await.unwrap();
        assert!(shown.refresh_base_root.is_some());
        let ops = [
            EditOp::Append(rows([count], "b")),
            EditOp::DeleteKeys { key_col: "id".into(), keys: vec!["0".into()] },
        ];
        let edited = store.edit_table(&shown, &schema, &ops).await.unwrap();
        // The old row index knows neither the new block nor the deleted row.
        assert!(edited.refresh_base_root.is_none() && store.rollback_overlay(&edited).is_err());
        let now = pairs(store, &edited).await;
        assert_eq!((now.len() as i64, now[1].clone()), (count, (2, "x".into())));
        assert_eq!(now.last(), Some(&(count, format!("b{count}"))));
    }
}

/// Whether a filter keeps a number.
type Matches = fn(i64) -> bool;

/// Small deterministic random numbers.
fn dice(state: &mut u64, sides: u64) -> u64 {
    *state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
    (*state >> 33) % sides
}

#[tokio::test(flavor = "multi_thread")]
async fn bounds_stay_sound_through_overlays_and_rollbacks() {
    let Fixture { store, .. } = &fixture(0);
    let schema = schema(&[("n", TypeSpec::Nullable(Box::new(TypeSpec::Int)))]);
    let filters: [(&str, Matches); 5] = [
        ("n = 5", |n| n == 5),
        ("n <> 5", |n| n != 5),
        ("n < 5", |n| n < 5),
        ("n > 5", |n| n > 5),
        ("n IS NOT NULL", |_| true),
    ];
    let state = &mut 7;
    let some = |state: &mut u64, len: usize| -> Vec<Option<i64>> {
        (0..len).map(|_| [None, Some(5), Some(5), Some(1), Some(9)][dice(state, 5) as usize]).collect()
    };
    let array = |values: &[Option<i64>]| std::sync::Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    for _ in 0..60 {
        let base = some(state, 3);
        let mut values = base.clone();
        let mut table =
            store.write_table(write(&schema, vec![batch(&schema, vec![array(&base)])])).await.unwrap();
        for _ in 0..4 {
            if dice(state, 3) == 0 && table.refresh_base_root.is_some() {
                (table, values) = (store.rollback_overlay(&table).unwrap(), base.clone());
            } else {
                let start = dice(state, 3) as usize;
                let len = 1 + dice(state, 3 - start as u64) as usize;
                let new = some(state, len);
                values[start..start + new.len()].copy_from_slice(&new);
                let rows = batch(&schema, vec![array(&new)]);
                let change = Replacement { block: 0, start_row: start as u64, columns: vec![0], rows };
                let slices = store.write_overlays("main", &table, &schema, vec![change]).await.unwrap();
                let req = OverlayRequest { base: table, slices, keep_refresh_base: true };
                table = store.apply_overlay(req).await.unwrap();
            }
            assert_eq!(read(store, request(&table, &schema)).await.column(0).as_ref(), &array(&values));
            for (sql, matches) in filters {
                let hinted = ScanRequest { filter_hint: Some(sql.into()), ..request(&table, &schema) };
                let skipped = collect(store, hinted).await.is_empty();
                assert!(!(skipped && values.iter().flatten().any(|n| matches(*n))), "{sql} on {values:?}");
            }
            let hinted = ScanRequest { filter_hint: Some("n IS NULL".into()), ..request(&table, &schema) };
            assert!(!collect(store, hinted).await.is_empty() || values.iter().all(Option::is_some));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_projection_leaves_overlays_of_other_columns_alone() {
    let Fixture { objects, store, .. } = &fixture(0);
    let schema = schema(&[("a", TypeSpec::Str), ("b", TypeSpec::Str), ("c", TypeSpec::Str)]);
    let column = |name: &str| texts((0..10).map(|i| format!("{name}{i}")));
    let base = batch(&schema, vec![column("a"), column("b"), column("c")]);
    let base = store.write_table(write(&schema, vec![base])).await.unwrap();
    let change = |columns: Vec<usize>| {
        let schema = columns.iter().map(|&i| schema[i].clone()).collect::<Vec<_>>();
        let rows = batch(&schema, columns.iter().map(|_| texts(["new"])).collect());
        Replacement { block: 0, start_row: 4, columns, rows }
    };
    assert!(
        store.write_overlays("main", &base, &schema, vec![change(vec![1, 1])]).await.is_err(),
        "one column cannot take two values"
    );
    let slices = store.write_overlays("main", &base, &schema, vec![change(vec![2])]).await.unwrap();
    let req = OverlayRequest { base, slices, keep_refresh_base: false };
    let shown = store.apply_overlay(req).await.unwrap();
    // The same columns under other numbers behave the same.
    let view = store.project(&shown, &[2, 0]).await.unwrap();
    let moved = vec![schema[2].clone(), schema[0].clone()];
    for (table, schema, columns, gets, value) in [
        (&shown, &schema, vec![0], 1, "a4"),
        (&shown, &schema, vec![1, 0], 1, "b4"),
        (&shown, &schema, vec![2], 2, "new"),
        (&view, &moved, vec![1], 1, "a4"),
        (&view, &moved, vec![0], 2, "new"),
    ] {
        objects.take();
        let rows = read(store, ScanRequest { projection: Some(columns), ..request(table, schema) }).await;
        assert_eq!(objects.take().gets, gets);
        assert_eq!(rows.column(0).slice(4, 1).as_ref(), texts([value]).as_ref());
    }
}
