use arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
use arrow::compute::concat_batches;

use super::*;
use crate::tables::columns::{SystemColumns, with_system_columns};

fn rows(ids: std::ops::Range<u64>) -> RecordBatch {
    let n = (ids.end - ids.start) as usize;
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(ids.clone().map(|i| i as i64))) as ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: ids.clone().map(|i| format!("r{i}")).collect(),
            positions: ids.map(|i| vec![i]).collect(),
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .inspect(|b| assert_eq!(b.num_rows(), n))
    .unwrap()
}

fn cells(ids: &[&str]) -> CellWrite {
    let batch = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
        (
            "y",
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("Y{i}")).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    CellWrite { batch }
}

/// A fragment's id, row count and data files (path, field ids).
type FragmentLayout = (u64, usize, Vec<(String, Vec<i32>)>);

fn layout(ds: &Dataset) -> Vec<FragmentLayout> {
    ds.get_fragments()
        .iter()
        .map(|f| {
            let m = f.metadata();
            (
                m.id,
                m.physical_rows.unwrap_or(0),
                m.files
                    .iter()
                    .map(|d| (d.path.to_string(), d.fields.to_vec()))
                    .collect(),
            )
        })
        .collect()
}

#[tokio::test]
async fn cells_are_data_files_in_their_rows_fragments() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    for k in 0..3u64 {
        t.append_rows("t", vec![rows(k * 10..k * 10 + 10)])
            .await
            .unwrap();
    }
    let before = layout(&t.latest("t").await.unwrap().unwrap());
    assert_eq!(before.len(), 3);

    // A computed column over every row: one new data file per fragment, no new fragment.
    let all: Vec<String> = (0..30).map(|i| format!("r{i}")).collect();
    let all: Vec<&str> = all.iter().map(String::as_str).collect();
    t.write_cells("t", vec![cells(&all)]).await.unwrap();
    let after = layout(&t.latest("t").await.unwrap().unwrap());
    assert_eq!(
        after.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
        before.iter().map(|f| (f.0, f.1)).collect::<Vec<_>>(),
        "rows stay in their fragments"
    );
    for (b, a) in before.iter().zip(&after) {
        assert_eq!(a.2.len(), b.2.len() + 1, "the column is one more data file");
    }

    // Recomputing one cell rewrites the column in that row's fragment only.
    t.write_cells("t", vec![cells(&["r12"])]).await.unwrap();
    let again = layout(&t.latest("t").await.unwrap().unwrap());
    assert_eq!(again[0].2, after[0].2);
    assert_eq!(again[2].2, after[2].2);
    assert_ne!(again[1].2, after[1].2);

    // A scan returns the rows in append order with their cells.
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t
        .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
        .await
        .unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    let ids = b.column(0).as_string::<i32>();
    let ys = b.column(1).as_string::<i32>();
    assert_eq!(ids.value(12), "r12");
    assert_eq!(ys.value(12), "Yr12");
    assert_eq!(ys.value(29), "Yr29");
}

#[tokio::test]
async fn cells_of_several_new_columns_are_one_commit() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let v0 = t.append_rows("t", vec![rows(0..4)]).await.unwrap().unwrap();
    let column = |name: &str, ids: &[&str]| CellWrite {
        batch: RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(ids.to_vec())) as ArrayRef),
            (
                name,
                Arc::new(Int64Array::from_iter_values(
                    ids.iter().map(|i| i[1..].parse::<i64>().unwrap()),
                )) as ArrayRef,
            ),
        ])
        .unwrap(),
    };
    let writes = vec![column("y", &["r0", "r1", "r2"]), column("z", &["r3", "r1"])];
    let v = t.write_cells("t", writes).await.unwrap().unwrap();
    assert_eq!(v, v0 + 1, "one commit");
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t
        .scan(&ds, Some(&["y".into(), "z".into()]), None, 100)
        .await
        .unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    let col = |i: usize| {
        let a = b.column(i).as_primitive::<arrow::datatypes::Int64Type>();
        (0..a.len())
            .map(|r| a.is_valid(r).then(|| a.value(r)))
            .collect::<Vec<_>>()
    };
    assert_eq!(col(0), [Some(0), Some(1), Some(2), None]);
    assert_eq!(col(1), [None, Some(1), None, Some(3)]);
}

async fn ys(t: &Tables) -> Vec<Option<String>> {
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t
        .scan(&ds, Some(&["_id".into(), "y".into()]), None, 100)
        .await
        .unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    let ys = b.column(1).as_string::<i32>();
    (0..b.num_rows())
        .map(|i| ys.is_valid(i).then(|| ys.value(i).to_string()))
        .collect()
}

#[tokio::test]
async fn prepared_appends_are_invisible_until_committed() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    assert!(
        t.prepare_append("t", &[rows(0..2)])
            .await
            .unwrap()
            .is_none(),
        "no table yet"
    );
    t.append_rows("t", vec![rows(0..2)]).await.unwrap();
    async fn count(t: &Tables) -> usize {
        let ds = t.latest("t").await.unwrap().unwrap();
        ds.count_rows(None).await.unwrap()
    }

    let kept = t.prepare_append("t", &[rows(2..5)]).await.unwrap().unwrap();
    let fenced = t.prepare_append("t", &[rows(5..9)]).await.unwrap().unwrap();
    assert_eq!(count(&t).await, 2, "written, not committed");
    // A prepared write crosses processes as bytes: a commit log entry.
    let kept = Prepared::decode(&kept.encode()).unwrap();
    assert_eq!(kept.rows(), 3);
    t.commit_prepared("t", kept).await.unwrap();
    assert_eq!(count(&t).await, 5);
    // The other one is never committed (its lease moved): no version references it.
    drop(fenced);
    let ds = t.latest("t").await.unwrap().unwrap();
    let referenced: usize = ds
        .get_fragments()
        .iter()
        .map(|f| f.metadata().files.len())
        .sum();
    let on_disk = std::fs::read_dir(tmp.store().join("tables/t.lance/data"))
        .unwrap()
        .count();
    assert_eq!(
        (referenced, on_disk),
        (2, 3),
        "one written file is referenced by no version"
    );

    // Rows adding a column append as rows.
    let wider = rows(9..10);
    let wider = RecordBatch::try_from_iter(
        wider
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .zip(wider.columns().iter().cloned())
            .chain([(
                "w".to_string(),
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            )]),
    )
    .unwrap();
    assert!(t.prepare_append("t", &[wider]).await.unwrap().is_none());
}

#[tokio::test]
async fn cells_of_rows_not_stored_yet_come_back_as_cells() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.append_rows("t", vec![rows(0..6)]).await.unwrap();
    t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
    // r9 is a row of the same commit log, not in the table yet.
    let (p, rest) = t
        .prepare_cells("t", &cells(&["r1", "r9"]).batch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p.rows(), 1);
    let rest = rest.unwrap();
    let ids = rest.column_by_name("_id").unwrap().as_string::<i32>();
    assert_eq!(ids.iter().collect::<Vec<_>>(), [Some("r9")]);
    assert!(rest.column_by_name("y").is_some());
}

#[tokio::test]
async fn cells_prepared_or_addressed_before_a_compaction_still_land_on_their_rows() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    for i in 0..3 {
        t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
            .await
            .unwrap();
    }
    t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
    let before = t.latest("t").await.unwrap().unwrap();
    let prepared = t
        .prepare_cells("t", &cells(&["r1"]).batch)
        .await
        .unwrap()
        .unwrap()
        .0;
    // r3's cell carries the address it was read at.
    let read: Vec<RecordBatch> = t
        .scan_addressed(&before, None, 100)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let read = concat_batches(&read[0].schema(), &read).unwrap();
    let ids = read.column_by_name("_id").unwrap().as_string::<i32>();
    let r3 = (0..read.num_rows())
        .find(|i| ids.value(*i) == "r3")
        .unwrap();
    let addr = read.column_by_name(ROWADDR_COLUMN).unwrap().slice(r3, 1);
    let mut addressed = cells(&["r3"]);
    addressed.batch = RecordBatch::try_from_iter(
        addressed
            .batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .zip(addressed.batch.columns().iter().cloned())
            .chain([(ROWADDR_COLUMN.to_string(), addr)]),
    )
    .unwrap();

    t.compact("t", Compaction::Merge).await.unwrap();
    assert_eq!(
        t.latest("t").await.unwrap().unwrap().get_fragments().len(),
        1
    );
    let stale = t.commit_prepared("t", prepared).await;
    assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
    let prepared = t
        .prepare_cells("t", &cells(&["r1"]).batch)
        .await
        .unwrap()
        .unwrap()
        .0;
    t.commit_prepared("t", prepared).await.unwrap();
    t.write_cells("t", vec![addressed]).await.unwrap();
    let y = |i: usize| Some(format!("Yr{i}"));
    assert_eq!(ys(&t).await, vec![y(0), y(1), None, y(3), None, None]);
}

#[tokio::test]
async fn a_new_column_prepared_before_a_compaction_is_prepared_again() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    for i in 0..3 {
        t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
            .await
            .unwrap();
    }
    let z = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["r1"])) as ArrayRef),
        ("z", Arc::new(StringArray::from(vec!["Zr1"])) as ArrayRef),
    ])
    .unwrap();
    let prepared = t.prepare_cells("t", &z).await.unwrap().unwrap().0;
    t.compact("t", Compaction::Merge).await.unwrap();
    let stale = t.commit_prepared("t", prepared).await;
    assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
    let prepared = t.prepare_cells("t", &z).await.unwrap().unwrap().0;
    t.commit_prepared("t", prepared).await.unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    let out = t.scan(&ds, Some(&["z".into()]), None, 100).await.unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    let zs = b.column(0).as_string::<i32>();
    assert_eq!(
        (0..6).map(|i| zs.is_valid(i)).collect::<Vec<_>>(),
        [false, true, false, false, false, false]
    );
}

async fn positions(t: &Tables) -> Vec<u64> {
    let ds = t.latest("t").await.unwrap().unwrap();
    let read: Vec<RecordBatch> = t
        .scan_addressed(&ds, None, 100)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    read.iter()
        .flat_map(|b| {
            let l = b.column_by_name("_pos").unwrap().as_list::<i32>().clone();
            (0..l.len()).map(move |i| crate::tables::pos_values(l.value(i).as_ref())[0])
        })
        .collect()
}

#[tokio::test]
async fn a_compaction_never_changes_read_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    // Eight fragments get the `_id` index; the ninth, appended after, has none, so
    // Lance's plan rewrites the first eight into one fragment with an id above it.
    for i in 0..9 {
        t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
            .await
            .unwrap();
    }
    let before = layout(&t.latest("t").await.unwrap().unwrap());
    t.compact("t", Compaction::Merge).await.unwrap();
    let after = layout(&t.latest("t").await.unwrap().unwrap());
    assert_eq!(after.len(), 2);
    assert_eq!(
        after[0], before[8],
        "the fragment the plan left is not rewritten"
    );
    assert_eq!(positions(&t).await, (0..18).collect::<Vec<_>>());

    // Lance's next plan joins every fragment in id order: the one holding rows 16..18
    // first. It is cut where table order breaks, so no fragment holds rows out of order.
    for i in 9..12 {
        t.append_rows("t", vec![rows(i * 2..i * 2 + 2)])
            .await
            .unwrap();
    }
    t.compact("t", Compaction::Merge).await.unwrap();
    assert_eq!(positions(&t).await, (0..24).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_compaction_commits_while_cells_are_written_all_along() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Arc::new(Tables::new(store));
    for i in 0..40 {
        t.append_rows("t", vec![rows(i * 4..i * 4 + 4)])
            .await
            .unwrap();
    }
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let (stop, written) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let writer = tokio::spawn({
        let (t, stop, written) = (t.clone(), stop.clone(), written.clone());
        async move {
            while !stop.load(Ordering::Relaxed) {
                let id = format!("r{}", written.load(Ordering::Relaxed) % 160);
                t.write_cells("t", vec![cells(&[&id])]).await.unwrap();
                written.fetch_add(1, Ordering::Relaxed);
            }
        }
    });
    while written.load(Ordering::Relaxed) < 2 {
        tokio::task::yield_now().await;
    }
    let compacted = t.compact("t", Compaction::Merge).await.unwrap();
    stop.store(true, Ordering::Relaxed);
    writer.await.unwrap();
    assert!(compacted.is_some(), "preempted by the cells' commits");
    assert_eq!(positions(&t).await, (0..160).collect::<Vec<_>>());
}

#[tokio::test]
async fn rows_written_out_of_order_are_stored_in_table_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    let take = |b: &RecordBatch, idx: Vec<u32>| {
        arrow::compute::take_record_batch(b, &UInt32Array::from(idx)).unwrap()
    };
    t.append_rows("t", vec![take(&rows(0..4), vec![2, 0, 3, 1])])
        .await
        .unwrap();
    t.upsert_rows("t", vec![take(&rows(4..8), vec![3, 1, 2, 0])])
        .await
        .unwrap();
    assert_eq!(positions(&t).await, (0..8).collect::<Vec<_>>());
}

#[tokio::test]
async fn cell_writes_prepared_from_one_version_conflict() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.append_rows("t", vec![rows(0..6)]).await.unwrap();
    t.write_cells("t", vec![cells(&["r0"])]).await.unwrap();
    // Two node runtimes prepare cells of other rows of one fragment on the same version.
    let a = t
        .prepare_cells("t", &cells(&["r1"]).batch)
        .await
        .unwrap()
        .unwrap()
        .0;
    let b = t
        .prepare_cells("t", &cells(&["r2"]).batch)
        .await
        .unwrap()
        .unwrap()
        .0;
    // Across a commit log, it still names the columns it writes (`Applied::columns`).
    let a = Prepared::decode(&a.encode()).unwrap();
    assert_eq!(a.cells(), Some(&["y".to_string()][..]));
    t.commit_prepared("t", a).await.unwrap();
    // Committed, the second would drop the first's cell: it is refused as stale.
    let stale = t.commit_prepared("t", b).await;
    assert!(stale.as_ref().is_err_and(is_commit_conflict), "{stale:?}");
    let y = |i: usize| Some(format!("Yr{i}"));
    assert_eq!(ys(&t).await, vec![y(0), y(1), None, None, None, None]);
    // Prepared again on the latest version, it keeps both.
    let b = t
        .prepare_cells("t", &cells(&["r2"]).batch)
        .await
        .unwrap()
        .unwrap()
        .0;
    t.commit_prepared("t", b).await.unwrap();
    assert_eq!(ys(&t).await, vec![y(0), y(1), y(2), None, None, None]);
    // Cells of a new column add it in the same commit. Two node runtimes adding it at
    // once: the second is stale, and prepared again it writes into the added column.
    let z = |id: &str| {
        RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(vec![id])) as ArrayRef),
            (
                "z",
                Arc::new(StringArray::from(vec![format!("Z{id}")])) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    let a = t.prepare_cells("t", &z("r3")).await.unwrap().unwrap().0;
    let b = t.prepare_cells("t", &z("r4")).await.unwrap().unwrap().0;
    t.commit_prepared("t", a).await.unwrap();
    let stale = t.commit_prepared("t", b).await;
    assert!(stale.as_ref().is_err_and(is_commit_conflict), "{stale:?}");
    let b = t.prepare_cells("t", &z("r4")).await.unwrap().unwrap().0;
    t.commit_prepared("t", b).await.unwrap();
    // Two different new columns prepared on one version: the second is stale too.
    let col = |name: &str| {
        RecordBatch::try_from_iter([
            ("_id", Arc::new(StringArray::from(vec!["r5"])) as ArrayRef),
            (
                name,
                Arc::new(StringArray::from(vec![name.to_string()])) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    let u = t.prepare_cells("t", &col("u")).await.unwrap().unwrap().0;
    let v = t.prepare_cells("t", &col("v")).await.unwrap().unwrap().0;
    t.commit_prepared("t", u).await.unwrap();
    let stale = t.commit_prepared("t", v).await;
    assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
    let v = t.prepare_cells("t", &col("v")).await.unwrap().unwrap().0;
    t.commit_prepared("t", v).await.unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert!(ds.schema().field("u").is_some() && ds.schema().field("v").is_some());
    let out = t.scan(&ds, Some(&["z".into()]), None, 100).await.unwrap();
    let b = concat_batches(&out[0].schema(), &out).unwrap();
    let zs = b.column(0).as_string::<i32>();
    let got: Vec<Option<&str>> = (0..6)
        .map(|i| zs.is_valid(i).then(|| zs.value(i)))
        .collect();
    assert_eq!(got, vec![None, None, None, Some("Zr3"), Some("Zr4"), None]);
    // A new column prepared before rows were appended in a new fragment: stale too.
    let w = t.prepare_cells("t", &col("w")).await.unwrap().unwrap().0;
    t.append_rows("t", vec![rows(6..8)]).await.unwrap();
    let stale = t.commit_prepared("t", w).await;
    assert!(stale.as_ref().is_err_and(is_stale), "{stale:?}");
    let w = t.prepare_cells("t", &col("w")).await.unwrap().unwrap().0;
    t.commit_prepared("t", w).await.unwrap();
    assert_eq!(
        t.latest("t")
            .await
            .unwrap()
            .unwrap()
            .count_rows(None)
            .await
            .unwrap(),
        8
    );
}

#[tokio::test]
async fn partial_cell_writes_keep_the_other_rows_values() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    t.append_rows("t", vec![rows(0..6)]).await.unwrap();
    let y = |i: usize| Some(format!("Yr{i}"));

    // The column's first cells: rows without one read NULL.
    t.write_cells("t", vec![cells(&["r1", "r3"])])
        .await
        .unwrap();
    assert_eq!(ys(&t).await, vec![None, y(1), None, y(3), None, None]);
    // Later cells of other rows keep the earlier ones, out of order too.
    t.write_cells("t", vec![cells(&["r4", "r0"])])
        .await
        .unwrap();
    assert_eq!(ys(&t).await, vec![y(0), y(1), None, y(3), y(4), None]);
    // A deleted row keeps its slot in the fragment.
    t.delete_ids("t", &["r2".into()]).await.unwrap();
    t.write_cells("t", vec![cells(&["r5"])]).await.unwrap();
    assert_eq!(ys(&t).await, vec![y(0), y(1), y(3), y(4), y(5)]);
    let ds = t.latest("t").await.unwrap().unwrap();
    let l = layout(&ds);
    assert_eq!((l.len(), l[0].1), (1, 6), "one fragment of 6 physical rows");
    assert_eq!(
        l[0].2.len(),
        2,
        "the rows' file and one file for the column"
    );
}

/// Rows of a `by=` output's commit: `per` rows of each of `buckets` buckets from index
/// `from` on, positions `[bucket, index]`, `x` = bucket * 100 000 + index.
fn bucket_rows(buckets: u64, from: u64, per: u64) -> RecordBatch {
    let mut ids = Vec::new();
    let mut positions = Vec::new();
    let mut xs = Vec::new();
    for b in 0..buckets {
        for i in from..from + per {
            ids.push(format!("b{b}-{i}"));
            positions.push(vec![b, i]);
            xs.push((b * 100_000 + i) as i64);
        }
    }
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from(xs)) as arrow::array::ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids,
            positions,
            job: Some("job-1".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

fn xs(batches: &[RecordBatch]) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name("x")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

/// Each fragment's rows are in `_pos` order, and how many chains the version has.
async fn chains_of(ds: &Dataset) -> usize {
    let spans = crate::tables::order::spans(ds, ds.fragments())
        .await
        .unwrap()
        .unwrap();
    for f in ds.get_fragments() {
        let mut sc = ds.scan();
        sc.with_fragments(vec![f.metadata().clone()]);
        sc.project(&["_pos"]).unwrap();
        let b: Vec<RecordBatch> = sc
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let b = concat_batches(&b[0].schema(), &b).unwrap();
        assert!(
            crate::tables::order::sorted_by_pos(&b),
            "fragment {} is out of order",
            f.id()
        );
    }
    crate::tables::order::chains(spans).len()
}

#[tokio::test]
async fn overlapping_fragments_read_in_table_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    // Six commits of a `by=` output: each spans every bucket.
    for k in 0..6 {
        t.upsert_rows("t", vec![bucket_rows(10, k * 3, 3)])
            .await
            .unwrap();
    }
    // Rows an upsert replaces keep their `_pos` in a fragment of their own.
    let mut replaced = bucket_rows(10, 4, 1);
    let x: ArrayRef = Arc::new(Int64Array::from(
        (0..10).map(|b| -(b as i64) - 1).collect::<Vec<_>>(),
    ));
    replaced = set_test_column(&replaced, "x", x);
    t.upsert_rows("t", vec![replaced]).await.unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(chains_of(&ds).await, 7);
    let mut want = Vec::new();
    for b in 0..10i64 {
        for i in 0..18 {
            want.push(if i == 4 { -b - 1 } else { b * 100_000 + i });
        }
    }
    assert_eq!(xs(&t.scan(&ds, None, None, 7).await.unwrap()), want);
    let cols = ["x".to_string()];
    let projected = t.scan(&ds, Some(&cols), None, 7).await.unwrap();
    assert_eq!(xs(&projected), want);
    assert!(projected.iter().all(|b| b.num_columns() == 1));
    let streamed: Vec<RecordBatch> = t
        .scan_stream(&ds, Some(&cols), None, 5)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(streamed.iter().all(|b| b.num_rows() <= 5));
    assert_eq!(xs(&streamed), want);
    let addressed: Vec<RecordBatch> = t
        .scan_addressed(&ds, None, 64)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(xs(&addressed), want);
    let filtered = t.scan(&ds, None, Some("x % 2 = 0"), 64).await.unwrap();
    let even: Vec<i64> = want.iter().copied().filter(|x| x % 2 == 0).collect();
    assert_eq!(xs(&filtered), even);
    // A scan of some of the fragments reads only those.
    let first = ds.fragments()[..2].to_vec();
    let some: Vec<RecordBatch> = t
        .scan_addressed(&ds, Some(first), 64)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut two: Vec<i64> = (0..10)
        .flat_map(|b| (0..6).map(move |i| b * 100_000 + i))
        .filter(|x| x % 100_000 != 4)
        .collect();
    two.sort();
    assert_eq!(xs(&some), two);
}

fn set_test_column(b: &RecordBatch, name: &str, a: ArrayRef) -> RecordBatch {
    let i = b.schema().index_of(name).unwrap();
    let mut columns = b.columns().to_vec();
    columns[i] = a;
    RecordBatch::try_new(b.schema(), columns).unwrap()
}

#[tokio::test]
async fn a_merge_of_fragments_listed_out_of_manifest_order_commits() {
    use lance::dataset::optimize::{CompactionOptions, commit_compaction};
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    for k in 0..5 {
        t.upsert_rows("t", vec![bucket_rows(4, k * 10, 10)])
            .await
            .unwrap();
    }
    let mut ds = t.latest("t").await.unwrap().unwrap();
    let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
    let f = ds.fragments().to_vec();
    // The last fragment first, then two that are not next to it.
    let group = vec![f[4].clone(), f[1].clone(), f[2].clone()];
    let params = WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    };
    let (result, perm) = crate::tables::order::rewrite(&ds, group, &params)
        .await
        .unwrap();
    let remap = Arc::new(crate::tables::order::Permuted::new(vec![perm]));
    commit_compaction(&mut ds, vec![result], remap, &CompactionOptions::default())
        .await
        .unwrap();
    assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
}

#[tokio::test]
async fn compaction_merges_overlapping_fragments_into_table_order() {
    let tmp = fg_testing::TempStore::new();
    let store = Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = Tables::new(store);
    // Enough rows for the `_id` index, which the compaction remaps.
    for k in 0..6 {
        t.upsert_rows("t", vec![bucket_rows(40, k * 250, 250)])
            .await
            .unwrap();
    }
    t.maintain_indexes("t").await.unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert!(
        ds.load_indices()
            .await
            .unwrap()
            .iter()
            .any(|i| i.name == ID_INDEX)
    );
    assert_eq!(chains_of(&ds).await, 6);
    let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
    assert!(want.windows(2).all(|w| w[0] < w[1]));
    // The index covers the first five commits; the sixth is merged once it does too.
    t.compact("t", Compaction::Merge).await.unwrap().unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(chains_of(&ds).await, 2);
    assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
    // The `_id` index names each row's new address.
    let ids = ["b0-0", "b17-999", "b39-1499", "b20-250"];
    let found = t
        .lookup_ids(&ds, &ids, &["_id".to_string(), "x".to_string()])
        .await
        .unwrap()
        .unwrap();
    let mut got: Vec<(String, i64)> = (0..found.num_rows())
        .map(|i| {
            (
                found.column(0).as_string::<i32>().value(i).to_string(),
                found
                    .column(1)
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .value(i),
            )
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![
            ("b0-0".to_string(), 0),
            ("b17-999".to_string(), 1_700_999),
            ("b20-250".to_string(), 2_000_250),
            ("b39-1499".to_string(), 3_901_499),
        ]
    );
    let indexed = ds
        .load_indices()
        .await
        .unwrap()
        .iter()
        .find(|i| i.name == ID_INDEX)
        .and_then(|i| i.fragment_bitmap.clone())
        .unwrap();
    assert_eq!(
        ds.fragments()
            .iter()
            .filter(|f| !indexed.contains(f.id as u32))
            .count(),
        1
    );
    // Ten more commits, which the index does not cover: chains past `MAX_CHAINS` are
    // merged once one segment covers them all.
    for k in 6..16 {
        t.upsert_rows("t", vec![bucket_rows(40, k * 250, 250)])
            .await
            .unwrap();
    }
    let ds = t.latest("t").await.unwrap().unwrap();
    assert_eq!(chains_of(&ds).await, 12);
    let want = xs(&t.scan(&ds, None, None, 4096).await.unwrap());
    assert!(want.windows(2).all(|w| w[0] < w[1]));
    t.compact("t", Compaction::Merge).await.unwrap().unwrap();
    let ds = t.latest("t").await.unwrap().unwrap();
    assert!(chains_of(&ds).await <= crate::tables::order::MAX_CHAINS);
    assert_eq!(xs(&t.scan(&ds, None, None, 4096).await.unwrap()), want);
    let found = t
        .lookup_ids(
            &ds,
            &["b3-3999", "b39-0"],
            &["_id".to_string(), "x".to_string()],
        )
        .await
        .unwrap()
        .unwrap();
    let mut got: Vec<i64> = found
        .column(1)
        .as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .to_vec();
    got.sort();
    assert_eq!(got, vec![303_999, 3_900_000]);
}
