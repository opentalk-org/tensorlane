use super::*;
use futures::FutureExt;

#[tokio::test]
async fn a_chunk_that_panics_finishes_with_an_error() {
    let r: Result<()> = caught("t", async { panic!("decoder state") }).await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains("t: panicked: decoder state"), "{e}");
}

#[tokio::test]
async fn finished_chunks_hold_their_rows_until_the_drain_takes_them() {
    let (slots, mut done) = Inflight::new(2 * 1024);
    for seq in 0..2 {
        slots.rows(1024).await.unwrap().finish(seq, Ok(None)).await;
    }
    assert!(
        slots.rows(1).now_or_never().is_none(),
        "two results wait for the drain: no third chunk starts"
    );
    let taken = done.recv().await.unwrap();
    assert!(slots.rows(1).now_or_never().is_none());
    drop(taken);
    assert!(slots.rows(1024).now_or_never().is_some());
    assert!(
        slots.all().now_or_never().is_none(),
        "a delete waits for the drain"
    );
}

#[tokio::test]
async fn a_version_no_job_made_holds_rows_without_cells() {
    use arrow::array::Int64Array;
    let tmp = fg_testing::TempStore::new();
    let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = fg_store::tables::Tables::new(store);
    let rows = |ids: &[&str]| {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from(vec![1; ids.len()])) as ArrayRef,
        )])
        .unwrap();
        fg_store::tables::with_system_columns(
            fg_store::tables::SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                job: None,
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    };
    let seen = t
        .upsert_rows("t", vec![rows(&["a"])])
        .await
        .unwrap()
        .unwrap();
    t.set_index("t", &["x".to_string()], None).await.unwrap();
    t.maintain_indexes("t").await.unwrap();
    let indexed = t.latest_version("t").await.unwrap().unwrap();
    // An edit committed that this node has not heard of yet, nor the catalog recorded.
    let edit = t
        .upsert_rows("t", vec![rows(&["b"])])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t.data_versions("t", seen, edit).await.unwrap(), [edit]);
    assert!(indexed > seen, "an index build");
    assert_eq!(
        t.data_versions("t", seen, indexed).await.unwrap(),
        [] as [u64; 0]
    );
    let wrote = |job: Option<&str>| [(edit, job.map(str::to_string))].into_iter().collect();
    let settles = |jobs| {
        let t = &t;
        async move { only_jobs_wrote(t, "t", seen, edit, &jobs).await.unwrap() }
    };
    assert!(!settles(Default::default()).await, "not recorded yet");
    assert!(!settles(wrote(None)).await, "an edit");
    assert!(settles(wrote(Some("job-1"))).await, "a job's cells");
}

#[tokio::test]
async fn a_reread_deletes_what_was_read_then_sends_the_latest_rows() {
    use arrow::array::Int64Array;
    let tmp = fg_testing::TempStore::new();
    let store = fg_store::Store::open(tmp.store().to_str().unwrap(), &tmp.cache())
        .await
        .unwrap();
    let t = fg_store::tables::Tables::new(store);
    let rows = |ids: &[&str], x: &[i64]| {
        let user =
            RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(x.to_vec())) as ArrayRef)])
                .unwrap();
        fg_store::tables::with_system_columns(
            fg_store::tables::SystemColumns {
                ids: ids.iter().map(|s| s.to_string()).collect(),
                positions: (0..ids.len() as u64).map(|i| vec![i]).collect(),
                job: None,
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    };
    let v1 = t
        .upsert_rows("t", vec![rows(&["a", "b", "c"], &[1, 2, 3])])
        .await
        .unwrap();
    t.upsert_rows("t", vec![rows(&["b", "d"], &[20, 4])])
        .await
        .unwrap();
    let v2 = t.delete("t", "_id = 'c'").await.unwrap().unwrap();
    let (read, msgs) = reread(&t, "t", v1.unwrap(), 2).await.unwrap();
    assert_eq!(read, v2);
    let msgs: Vec<Msg> = msgs.try_collect().await.unwrap();
    let ids = |deleted: bool| -> Vec<String> {
        let mut v: Vec<String> = msgs
            .iter()
            .filter(|m| m.kind.is_deleted() == deleted)
            .flat_map(|m| strings(&m.batch, "_id").into_iter().flatten())
            .collect();
        v.sort();
        v
    };
    assert_eq!(ids(true), ["a", "b", "c"]);
    assert_eq!(ids(false), ["a", "b", "d"]);
    let first_row = msgs.iter().position(|m| !m.kind.is_deleted()).unwrap();
    assert!(msgs[first_row..].iter().all(|m| !m.kind.is_deleted()));
    let b = msgs
        .iter()
        .find(|m| !m.kind.is_deleted() && strings(&m.batch, "_id").contains(&Some("b".into())));
    let b = &b.unwrap().batch;
    let i = strings(b, "_id")
        .iter()
        .position(|s| s.as_deref() == Some("b"))
        .unwrap();
    let x = b
        .column_by_name("x")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(x.value(i), 20);
}

#[test]
fn chunks_grow_while_fast_and_shrink_to_fit_slow_rows() {
    let ms = Duration::from_millis;
    let c = ChunkRows::new(1, 1024, 4);
    c.finished(1, computed(ms(1)), ms(1));
    assert_eq!(c.rows(), 2, "growth at most doubles");
    for _ in 0..20 {
        c.finished(c.rows(), computed(ms(1)), ms(1));
    }
    assert_eq!(c.rows(), 1024);
    c.finished(1024, computed(ms(10 * 1024)), ms(10 * 1024));
    assert_eq!(c.rows(), 10, "10 ms per row: 100 ms chunks");
    c.finished(
        10,
        computed(Duration::from_secs(30)),
        Duration::from_secs(30),
    );
    assert_eq!(c.rows(), 1);
    let batched = ChunkRows::new(64, 1024, 4);
    batched.finished(
        64,
        computed(Duration::from_secs(10)),
        Duration::from_secs(10),
    );
    assert_eq!(batched.rows(), 64, "never below a batch= max_items");
}

fn computed(compute: Duration) -> Worked {
    Worked {
        compute,
        queued: Duration::ZERO,
    }
}

#[test]
fn lanes_open_while_chunks_wait_longer_than_they_compute() {
    let ms = Duration::from_millis;
    let c = ChunkRows::new(1, 1024, 4);
    let held: Vec<_> = (0..4)
        .map(|_| c.lane().now_or_never().unwrap().unwrap())
        .collect();
    assert!(c.lane().now_or_never().is_none(), "4 lanes at first");
    c.finished(1, computed(ms(100)), ms(110));
    assert!(
        c.lane().now_or_never().is_none(),
        "a chunk that barely waits opens none"
    );
    c.finished(10, computed(ms(100)), ms(500));
    assert_eq!(c.lanes.available_permits(), 1, "one lane at a time");
    for _ in 0..30 {
        c.finished(10, computed(ms(100)), ms(500));
    }
    assert_eq!(c.lanes.available_permits(), 16, "5 times as long: 20 lanes");
    c.finished(10, computed(ms(100)), ms(200));
    assert_eq!(c.lanes.available_permits(), 16, "lanes never close");
    for _ in 0..2 * CHUNKS {
        c.finished(10, computed(ms(1)), Duration::from_secs(1));
    }
    drop(held);
    assert_eq!(c.lanes.available_permits(), CHUNKS);
}

#[test]
fn chunks_waiting_for_busy_workers_open_no_lanes() {
    let ms = Duration::from_millis;
    let c = ChunkRows::new(1, 1024, 4);
    let queued = Worked {
        compute: ms(100),
        queued: ms(400),
    };
    for _ in 0..10 {
        c.finished(10, queued, ms(500));
    }
    assert_eq!(
        c.lanes.available_permits(),
        4,
        "the workers are the bottleneck"
    );
    c.finished(
        10,
        Worked {
            compute: ms(100),
            queued: ms(100),
        },
        ms(500),
    );
    assert_eq!(
        c.lanes.available_permits(),
        5,
        "300 ms waiting for the store"
    );
}
