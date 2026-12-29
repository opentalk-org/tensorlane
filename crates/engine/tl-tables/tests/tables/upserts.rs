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
