//! Upserts change known rows where they are.
use arrow_array::{ArrayRef, RecordBatch};
use tl_graph::TypeSpec;
use tl_tables::{EditOp, ScanRequest, TableStore, Tables};
use tl_types::TableRoot;

use crate::support::*;

fn upsert(batch: RecordBatch) -> EditOp {
    EditOp::Upsert { key_col: "id".into(), batch }
}

fn named(id: i64, version: &str) -> (i64, String) {
    (id, format!("{version}{id}"))
}

async fn edited(store: &TableStore, base: &TableRoot, batch: RecordBatch) -> TableRoot {
    store.edit_table(base, &keyed(), &[upsert(batch)]).await.unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn scattered_rows_of_a_block_share_one_slice() {
    let Fixture { objects, store, .. } = &fixture(0);
    let base = store.write_table(write(&keyed(), vec![rows(0..140_000, "a")])).await.unwrap();
    objects.take();
    // Every second row of the first block, and three rows of the last one.
    let ids: Vec<i64> = (0..32_768).map(|id| 2 * id).chain([131_080, 131_090, 139_999]).collect();
    let table = edited(store, &base, rows(ids.iter().rev().copied(), "~b")).await;
    let requests = objects.take();
    assert!(requests.puts == 2, "one pack and one page of indexes: {requests:?}");
    assert_eq!(table.rows, base.rows);
    let changed: std::collections::HashSet<_> = ids.iter().copied().collect();
    let expected = |id| named(id, if changed.contains(&id) { "~b" } else { "a" });
    assert_eq!(pairs(store, &table).await, (0..140_000).map(expected).collect::<Vec<_>>());
    let hinted = ScanRequest { filter_hint: Some("text >= '~'".into()), ..request(&table, &keyed()) };
    let seen: usize = collect(store, hinted).await.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(seen, 65_536 + 8_928, "bounds cover the new values, and one block has none");
    // All rows keep their ID. The index tells which of them changed.
    let index = store.row_index(&table).await.unwrap();
    assert_eq!(index.runs, store.row_index(&base).await.unwrap().runs);
    let drawn: Vec<_> = index.drawn.iter().flat_map(|(rows, _)| rows.clone()).collect();
    assert_eq!(drawn, ids.iter().map(|id| *id as u64).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_another_one_only_after_its_own_change() {
    let Fixture { store, .. } = &fixture(0);
    let base = store.write_table(write(&keyed(), vec![rows(0..10, "a")])).await.unwrap();
    let first = edited(store, &base, rows([1, 5], "b")).await;
    let second = edited(store, &first, rows([1], "c")).await;
    // The last change hides the rest of the first one.
    let third = edited(store, &second, rows([5], "d")).await;
    let mut names = Vec::new();
    for table in [&base, &first, &second, &third] {
        let index = store.row_index(table).await.unwrap();
        names.push([1, 5, 6].map(|row| index.drawing(row).copied()));
    }
    assert!(names[0] == [None; 3] && names.iter().all(|row| row[2].is_none()));
    assert!(names[1][0].is_some() && names[2][0] != names[1][0] && names[3][0] == names[2][0]);
    assert!(names[1][1].is_some() && names[2][1] == names[1][1] && names[3][1] != names[2][1]);
    let now = pairs(store, &third).await;
    assert_eq!((now[1].clone(), now[5].clone(), now.len()), (named(1, "c"), named(5, "d"), 10));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_takes_any_number_of_changes() {
    let Fixture { store, .. } = &fixture(0);
    let mut table = store.write_table(write(&keyed(), vec![rows(0..2_000, "a")])).await.unwrap();
    let mut expected = pairs(store, &table).await;
    for step in 0..400_i64 {
        let (version, ids) = (format!("v{step}-"), [step * 7 % 2_000, step * 3 % 50]);
        let ids = if ids[0] == ids[1] { &ids[..1] } else { &ids[..] };
        table = edited(store, &table, rows(ids.iter().copied(), &version)).await;
        for &id in ids {
            expected[id as usize] = named(id, &version);
        }
    }
    assert_eq!(pairs(store, &table).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn later_steps_find_changed_rows_by_their_new_values() {
    let Fixture { store, .. } = &fixture(0);
    let free = schema(&[("id", TypeSpec::Int), ("text", TypeSpec::Str)]);
    let base = store.write_table(write(&free, vec![rows(0..5, "a")])).await.unwrap();
    let delete = |text: &str| EditOp::DeleteKeys { key_col: "text".into(), keys: vec![text.into()] };
    let ops = [
        EditOp::Append(rows([5, 6], "a")),
        upsert(rows([1, 2, 5, 6], "b")),
        delete("a1"),
        delete("b2"),
        delete("a5"),
        delete("b6"),
        delete("a4"),
        // This row is gone, so it comes back at the end.
        upsert(rows([2, 3], "c")),
    ];
    let table = store.edit_table(&base, &free, &ops).await.unwrap();
    let expected = [named(0, "a"), named(1, "b"), named(3, "c"), named(5, "b"), named(2, "c")];
    assert_eq!((pairs(store, &table).await, table.rows), (expected.to_vec(), 5));
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_of_keys_alone_have_nothing_to_change() {
    let Fixture { store, .. } = &fixture(0);
    let schema = keyed()[..1].to_vec();
    let keys = |ids: Vec<i64>| batch(&schema, vec![ints(ids) as ArrayRef]);
    let base = store.write_table(write(&schema, vec![keys(vec![1, 2])])).await.unwrap();
    let same = store.edit_table(&base, &schema, &[upsert(keys(vec![2]))]).await.unwrap();
    assert_eq!(same, base);
    let more = store.edit_table(&base, &schema, &[upsert(keys(vec![2, 3]))]).await.unwrap();
    assert_eq!(more.rows, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn row_ids_name_the_rows_that_an_edit_means() {
    let Fixture { store, .. } = &fixture(0);
    let mut free = keyed();
    free[0].key = false;
    for schema in [keyed(), free] {
        let has_key = schema[0].key;
        let edit = |base: TableRoot, op: EditOp| {
            let (schema, store) = (schema.clone(), store.clone());
            async move { store.edit_table(&base, &schema, &[op]).await }
        };
        let update = |ids: Vec<u64>, batch| EditOp::UpsertId { rows: ids, batch };
        let base = store.write_table(write(&schema, vec![rows(0..70_000, "a")])).await.unwrap();
        // One row in each block. Removing them again is fine.
        let gone = EditOp::DeleteId { rows: vec![66_000, 1] };
        let less = edit(base, gone.clone()).await.unwrap();
        assert_eq!(less.rows, 69_998);
        assert_eq!(edit(less.clone(), gone).await.unwrap(), less);
        let table = edit(less, update(vec![69_999, 2], rows([69_999, 2], "b"))).await.unwrap();
        let version = |id: i64| if [2, 69_999].contains(&id) { "b" } else { "a" };
        let ids = (0..70_000).filter(|id| ![1, 66_000].contains(id));
        let expected: Vec<_> = ids.map(|id| named(id, version(id))).collect();
        assert!(pairs(store, &table).await == expected, "every row stays in its place");

        for (op, reason) in [
            (update(vec![1], rows([1], "c")), "unknown or deleted"),
            (update(vec![70_000], rows([70_000], "c")), "unknown or deleted"),
            (update(vec![5, 5], rows([5, 5], "c")), "duplicate"),
            (update(vec![5, 6], rows([5], "c")), "one ID for each row"),
        ] {
            let error = edit(table.clone(), op).await.unwrap_err();
            assert!(error.to_string().contains(reason), "{reason}: {error}");
        }
        let twice = edit(table.clone(), EditOp::DeleteId { rows: vec![5, 5] }).await.unwrap();
        let once = edit(table.clone(), EditOp::DeleteId { rows: vec![5] }).await.unwrap();
        assert_eq!(twice.rows, 69_997);
        assert_eq!(pairs(store, &twice).await, pairs(store, &once).await);
        let moved = edit(table.clone(), update(vec![5], rows([900_000], "c"))).await;
        assert_eq!(moved.is_err(), has_key, "only a key cannot change: {moved:?}");
        // A key that is free again belongs to a new row.
        let more = edit(table, EditOp::Append(rows([1], "d"))).await.unwrap();
        assert_eq!(pairs(store, &more).await.last(), Some(&named(1, "d")));
        let again = edit(more, update(vec![70_000], rows([1], "e"))).await.unwrap();
        assert_eq!(pairs(store, &again).await.last(), Some(&named(1, "e")));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn edits_by_row_id_see_the_operations_before_them() {
    let Fixture { store, .. } = &fixture(0);
    let base = store.write_table(write(&keyed(), vec![rows(0..3, "a")])).await.unwrap();
    let ops = [
        EditOp::Append(rows([3, 4], "a")),
        EditOp::UpsertId { rows: vec![4, 0], batch: rows([4, 0], "b") },
        EditOp::DeleteId { rows: vec![3, 1] },
        EditOp::Append(rows([3], "c")),
    ];
    let table = store.edit_table(&base, &keyed(), &ops).await.unwrap();
    let expected = [named(0, "b"), named(2, "a"), named(4, "b"), named(3, "c")];
    assert_eq!(pairs(store, &table).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_of_several_updates_of_a_row_wins() {
    let Fixture { store, .. } = &fixture(0);
    let base = store.write_table(write(&keyed(), vec![rows(0..3, "a")])).await.unwrap();
    let update = |version| EditOp::UpsertId { rows: vec![1], batch: rows([1], version) };
    let between = || EditOp::Append(rows([3], "a"));
    let next = [update("b"), update("c"), between()];
    let apart = [update("b"), between(), update("c")];
    for ops in [next, apart] {
        let table = store.edit_table(&base, &keyed(), &ops).await.unwrap();
        let expected = [named(0, "a"), named(1, "c"), named(2, "a"), named(3, "a")];
        assert_eq!(pairs(store, &table).await, expected);
    }
}
