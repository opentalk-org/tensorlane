use arrow::array::{ArrayRef, Int64Array};

use super::read::{existing_rows, id_addresses};
use super::*;
use crate::tables::columns::{SystemColumns, with_system_columns};
use crate::tables::indexes::ID_INDEX_MIN_ROWS;

fn rows(ids: &[String], pos: &[u64], job: &str) -> RecordBatch {
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(pos.iter().map(|p| *p as i64))) as ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: ids.to_vec(),
            positions: pos.iter().map(|p| vec![*p]).collect(),
            job: Some(job.into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

fn ids(r: std::ops::Range<u64>) -> Vec<String> {
    r.map(|i| format!("r{i}")).collect()
}

#[tokio::test]
async fn the_write_creating_a_table_keeps_one_row_per_id() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let again = vec![
        rows(&ids(0..2), &[0, 1], "job-a"),
        rows(&ids(1..2), &[1], "job-a"),
    ];
    t.upsert_rows("t", again).await.unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 2);
    let err = t
        .upsert_rows(
            "u",
            vec![rows(&["r1".into(), "r1".into()], &[1, 2], "job-a")],
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("duplicate _id \"r1\""), "{err}");
}

#[tokio::test]
async fn duplicate_ids_across_commits_fail_retries_do_not() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.upsert_rows("t", vec![rows(&ids(0..3), &[0, 1, 2], "job-a")])
        .await
        .unwrap();
    // The same rows again (a retried commit) replace themselves.
    t.upsert_rows("t", vec![rows(&ids(1..3), &[1, 2], "job-a")])
        .await
        .unwrap();
    assert_eq!(
        t.latest("t")
            .await
            .unwrap()
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        3
    );
    // A later batch of the same job yielding an existing _id at a new position fails.
    let err = t
        .upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-a")])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("duplicate _id \"r1\""), "{err}");
    // Within one write, too.
    let err = t
        .upsert_rows(
            "t",
            vec![rows(&["r9".into(), "r9".into()], &[9, 10], "job-a")],
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("duplicate _id \"r9\""), "{err}");
    // Another job recomputing the table replaces the row.
    t.upsert_rows("t", vec![rows(&["r1".to_string()], &[7], "job-b")])
        .await
        .unwrap();
    assert_eq!(
        t.latest("t")
            .await
            .unwrap()
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn large_tables_index_their_ids() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let n = ID_INDEX_MIN_ROWS + 10;
    let pos: Vec<u64> = (0..n).collect();
    t.upsert_rows("t", vec![rows(&ids(0..n), &pos, "job-a")])
        .await
        .unwrap();
    t.upsert_rows(
        "t",
        vec![rows(
            &ids(n..n + 5),
            &[n, n + 1, n + 2, n + 3, n + 4],
            "job-a",
        )],
    )
    .await
    .unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    let idx = ds.load_indices().await.unwrap();
    assert!(idx.iter().any(|i| i.name == ID_INDEX));
    assert_eq!(ds.count_rows(None).await.unwrap() as u64, n + 5);
    // A probe of new and existing ids through the index finds exactly the existing ones.
    let probe = rows(
        &["r3".into(), "zz".into(), format!("r{}", n + 4)],
        &[3, 0, n + 4],
        "job-a",
    );
    assert_eq!(existing_rows(&ds, &probe).await.unwrap().len(), 2);
}

#[tokio::test]
async fn index_lookups_skip_deleted_rows_and_read_the_unindexed_tail() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let n = ID_INDEX_MIN_ROWS + 10;
    let pos: Vec<u64> = (0..n).collect();
    t.upsert_rows("t", vec![rows(&ids(0..n), &pos, "job-a")])
        .await
        .unwrap();
    // The second commit indexes `_id`; the last one is a tail the index does not cover.
    t.upsert_rows("t", vec![rows(&ids(n..n + 1), &[n], "job-a")])
        .await
        .unwrap();
    t.delete_ids("t", &["r7".to_string()]).await.unwrap();
    t.upsert_rows(
        "t",
        vec![rows(&ids(n + 1..n + 3), &[n + 1, n + 2], "job-a")],
    )
    .await
    .unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    let idx = ds.load_indices().await.unwrap();
    let covered = idx.iter().find(|i| i.name == ID_INDEX).unwrap();
    assert!(
        ds.get_fragments().iter().any(|f| !covered
            .fragment_bitmap
            .as_ref()
            .unwrap()
            .contains(f.id() as u32)),
        "the last commit is not folded into the index yet"
    );
    let want = ["r3", "r7", format!("r{}", n + 1).leak(), "missing"];
    let found = id_addresses(&ds, &want).await.unwrap();
    let mut got: Vec<&str> = found.keys().map(String::as_str).collect();
    got.sort_unstable();
    let tail = format!("r{}", n + 1);
    let mut expected = vec!["r3", tail.as_str()];
    expected.sort_unstable();
    assert_eq!(got, expected);
    let rows_of = t
        .lookup_ids(&ds, &want, &["_id".to_string()])
        .await
        .unwrap()
        .unwrap();
    let mut got: Vec<&str> = rows_of
        .column(0)
        .as_string::<i32>()
        .iter()
        .flatten()
        .collect();
    got.sort_unstable();
    assert_eq!(got, expected);
    // A deleted id written again is a new row, not a duplicate.
    t.upsert_rows("t", vec![rows(&["r7".into()], &[7], "job-b")])
        .await
        .unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap() as u64, n + 3);
}
