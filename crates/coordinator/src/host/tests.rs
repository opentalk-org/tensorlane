use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
use fg_store::tables::{RefTarget, SystemColumns, ref_tag, with_system_columns};
use futures::TryStreamExt;

use super::*;

fn budget() -> fg_core::Budget {
    fg_core::Budget::new(1 << 30)
}

fn numbered(from: i64, n: i64) -> RecordBatch {
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(from..from + n)) as ArrayRef,
    )])
    .unwrap();
    with_system_columns(
        SystemColumns {
            ids: (from..from + n).map(|i| format!("r{i}")).collect(),
            positions: (from..from + n).map(|i| vec![i as u64]).collect(),
            job: Some("job-0".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap()
}

async fn count(host: &ProjectHost, sql: &str) -> i64 {
    let out: Vec<RecordBatch> = host
        .sql
        .query(sql, &Params::None, &fg_store::sql::Snapshot::default())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    out[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn system_tables_get_a_btree_on_job() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    let system = SystemWriter::new(host.tables.clone(), None);
    system.call(fg_store::system::CallEvent {
        id: "c".into(),
        job: "j".into(),
        op: "o".into(),
        op_key: "k".into(),
        call_key: None,
        partition: 0,
        worker: "w".into(),
        attempt: 0,
        started: 0,
        finished: None,
        status: "running".into(),
        rows_in: 0,
        rows_out: 0,
        rows_cached: 0,
        cursor: None,
        gpu_seconds: 0.0,
        times: None,
        args: None,
    });
    system.flush().await.unwrap();
    // A system table's indexes are brought up to date beside its commits.
    host.tables.upkept(&["fg.calls".to_string()]).await;
    let query = "SELECT op FROM fg.calls WHERE job = 'j'";
    let df = host
        .sql
        .dataframe(query, &Params::None, &fg_store::sql::Snapshot::default())
        .await
        .unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan = datafusion::physical_plan::displayable(plan.as_ref())
        .indent(true)
        .to_string();
    assert!(plan.contains("__fg_btree_job"), "{plan}");
}

/// Retention with no window, over and over, while a job appends (compacting the table
/// every `COMPACT_AFTER` commits) and a reader counts its rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_while_a_job_commits_and_reads_keeps_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    host.declare("t", None, None).await.unwrap();
    let commits = fg_store::tables::COMPACT_AFTER as i64 * 3;
    let done = std::sync::atomic::AtomicBool::new(false);
    let writer = async {
        for i in 0..commits {
            let v = host
                .tables
                .append_rows("t", vec![numbered(i * 10, 10)])
                .await
                .unwrap()
                .unwrap();
            host.tables.appended("t");
            // A job that read the table after its first 5 commits.
            if i == 4 {
                host.tables.tag("t", "job-early", v).await.unwrap();
            }
        }
        done.store(true, std::sync::atomic::Ordering::SeqCst);
    };
    let reader = async {
        let mut seen = 0;
        while !done.load(std::sync::atomic::Ordering::SeqCst) {
            let n = count(&host, "SELECT count(*) FROM t").await;
            assert!(n >= seen, "{n} rows after {seen}");
            seen = n;
        }
    };
    let gc = async {
        let mut runs = 0;
        while !done.load(std::sync::atomic::Ordering::SeqCst) {
            host.collect(Duration::ZERO).await.unwrap();
            runs += 1;
        }
        runs
    };
    let ((), (), runs) = tokio::join!(writer, reader, gc);
    assert!(runs > 1, "gc ran {runs} times");
    host.collect(Duration::ZERO).await.unwrap();
    assert_eq!(count(&host, "SELECT count(*) FROM t").await, commits * 10);
    assert_eq!(
        count(&host, "SELECT count(DISTINCT _id) FROM t").await,
        commits * 10
    );
    let early = host.tables.tag_version("t", "job-early").await.unwrap();
    let ds = host.tables.latest("t").await.unwrap().unwrap();
    let ds = ds.checkout_version(early.unwrap()).await.unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 50);
}

fn job_row(id: &str, status: &str) -> fg_store::catalog::JobRow {
    let now = fg_store::catalog::now_micros();
    fg_store::catalog::JobRow {
        id: id.into(),
        name: None,
        status: status.into(),
        submitted: now,
        started: None,
        finished: (status != "running").then_some(now),
        git_commit: None,
        git_dirty_hash: None,
        bundle: None,
        client_host: None,
        targets: "[]".into(),
        pinned: false,
        inputs: "[]".into(),
        error: None,
    }
}

#[tokio::test]
async fn retention_removes_a_collected_jobs_tag_once_its_version_is_not_the_latest() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    host.declare("t", None, None).await.unwrap();
    let v = host
        .tables
        .append_rows("t", vec![numbered(0, 10)])
        .await
        .unwrap()
        .unwrap();
    host.catalog
        .insert_job(&job_row("job-f", "succeeded"))
        .await
        .unwrap();
    host.tables.tag("t", "job-f", v).await.unwrap();
    let report = host.collect(Duration::ZERO).await.unwrap();
    assert_eq!(report.jobs_collected, ["job-f"]);
    assert_eq!(
        host.tables.tag_version("t", "job-f").await.unwrap(),
        Some(v)
    );
    host.tables
        .append_rows("t", vec![numbered(10, 10)])
        .await
        .unwrap();
    host.collect(Duration::ZERO).await.unwrap();
    assert_eq!(host.tables.tag_version("t", "job-f").await.unwrap(), None);
    let ds = host.tables.latest("t").await.unwrap().unwrap();
    assert_eq!(ds.versions().await.unwrap().len(), 1);
}

#[tokio::test]
async fn retention_keeps_the_blobs_of_versions_inside_the_window() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    host.declare("t", None, None).await.unwrap();
    let blob = host
        .store
        .blobs()
        .put_bytes(b"in the window".to_vec())
        .await
        .unwrap();
    // The window ends between the blob's write and the version that names it.
    let window_end = fg_store::catalog::now_micros();
    let file = datafusion::arrow::datatypes::Field::new(
        "f",
        datafusion::arrow::datatypes::DataType::Utf8,
        true,
    )
    .with_metadata([("fg.blob".to_string(), "1".to_string())].into());
    let user = RecordBatch::try_new(
        Arc::new(datafusion::arrow::datatypes::Schema::new(vec![file])),
        vec![Arc::new(StringArray::from(vec![blob.as_str()])) as ArrayRef],
    )
    .unwrap();
    let rows = with_system_columns(
        SystemColumns {
            ids: vec!["a".into()],
            positions: vec![vec![0]],
            job: Some("job-0".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap();
    let named = host
        .tables
        .append_rows("t", vec![rows])
        .await
        .unwrap()
        .unwrap();
    host.tables.delete("t", "_id = 'a'").await.unwrap();
    let window = (fg_store::catalog::now_micros() - window_end) as u64;
    host.collect(Duration::from_micros(window)).await.unwrap();
    let ds = host.tables.latest("t").await.unwrap().unwrap();
    assert!(
        ds.checkout_version(named).await.is_ok(),
        "inside the window"
    );
    assert!(host.store.blobs().exists(&blob).await.unwrap());
}

#[tokio::test]
async fn retention_leaves_a_running_jobs_tag_on_the_version_it_reads() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    host.declare("t", None, None).await.unwrap();
    host.tables
        .append_rows("t", vec![numbered(0, 10)])
        .await
        .unwrap();
    host.tables.delete("t", "_id = 'r0'").await.unwrap();
    host.catalog
        .insert_job(&job_row("job-r", "running"))
        .await
        .unwrap();
    let read = host.tables.latest("t").await.unwrap().unwrap();
    host.tables
        .tag("t", "job-r", read.version().version)
        .await
        .unwrap();
    host.collect(Duration::ZERO).await.unwrap();
    assert_eq!(
        host.tables.tag_version("t", "job-r").await.unwrap(),
        Some(read.version().version)
    );
    let rows: Vec<RecordBatch> = read
        .scan()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 9);
}

#[tokio::test]
async fn retention_is_applied_at_each_tick_while_the_host_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let host = Arc::new(
        ProjectHost::open(
            "p",
            dir.path().join("store").to_str().unwrap(),
            &dir.path().join("cache"),
            None,
            None,
            budget(),
        )
        .await
        .unwrap(),
    );
    host.declare("t", None, None).await.unwrap();
    for i in 0..3 {
        host.tables
            .append_rows("t", vec![numbered(i * 10, 10)])
            .await
            .unwrap();
    }
    let versions = || async {
        let ds = host.tables.latest("t").await.unwrap().unwrap();
        ds.versions().await.unwrap().len()
    };
    assert_eq!(versions().await, 3);
    collect_on(
        Arc::downgrade(&host),
        Duration::ZERO,
        futures::stream::iter([()]),
    )
    .await;
    assert_eq!(versions().await, 1);
    assert_eq!(count(&host, "SELECT count(*) FROM t").await, 30);
    // A closed host ends the loop at its next tick.
    let closed = Arc::downgrade(&host);
    drop(host);
    collect_on(closed, Duration::ZERO, futures::stream::repeat(())).await;
}

#[tokio::test]
async fn a_stale_lease_writes_no_references() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    let user = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int64Array::from_iter_values(0..10)) as ArrayRef,
    )])
    .unwrap();
    let rows = with_system_columns(
        SystemColumns {
            ids: (0..10).map(|i| format!("r{i}")).collect(),
            positions: (0..10).map(|i| vec![i]).collect(),
            job: Some("job-0".into()),
            parents: None,
            call: None,
        },
        &user,
    )
    .unwrap();
    let version = host
        .tables
        .append_rows("t", vec![rows])
        .await
        .unwrap()
        .unwrap();
    let runs = RecordBatch::try_from_iter([
        ("fragment", Arc::new(UInt64Array::from(vec![0])) as ArrayRef),
        ("offset", Arc::new(UInt64Array::from(vec![2])) as ArrayRef),
        ("rows", Arc::new(UInt64Array::from(vec![5])) as ArrayRef),
    ])
    .unwrap();
    let target = RefTarget {
        table: "t".into(),
        version,
        columns: vec![("x".into(), "x".into())],
        job: "job-1".into(),
    };
    let entry = |table: &str, generation: u64| fg_store::partitions::LogEntry {
        job: "job-1".into(),
        generation,
        merged: vec![],
        table: table.into(),
        kind: String::new(),
        partitions: None,
        rows: 0,
        offset: 0,
        len: 0,
        predicate: None,
        ..Default::default()
    };
    let refs = || fg_store::partitions::Write::Refs {
        runs: runs.clone(),
        target: target.clone(),
    };
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 1,
        written: 0,
        entries: vec![],
        built: None,
    };
    let path = "logs/n/1.fglog";
    fg_store::partitions::write_log(
        &host.store,
        path,
        footer,
        vec![
            (entry("stale", 1), refs()),
            (entry("fresh", 2), refs()),
            (entry("fg.calls", 1), refs()),
        ],
    )
    .await
    .unwrap();
    let built = host
        .compact_log(
            path,
            None,
            // System records pass alone; they go with their lease's outputs.
            |_, table, generation| match generation {
                _ if table.starts_with("fg.") => Ok(()),
                2 => Ok(()),
                _ => Err(Error::Planning("stale lease".into())),
            },
            |_, _| fg_store::partitions::Rows::MayExist,
        )
        .await
        .unwrap();
    assert!(
        matches!(built[0], fg_store::partitions::Built::Refused(_))
            && matches!(built[1], fg_store::partitions::Built::Applied(Some(_)))
            && matches!(built[2], fg_store::partitions::Built::Refused(_)),
        "{built:?}"
    );
    assert!(host.tables.latest("stale").await.unwrap().is_none());
    assert!(host.tables.latest("fg.calls").await.unwrap().is_none());
    let fresh = host.tables.latest("fresh").await.unwrap().unwrap();
    assert_eq!(RefTarget::of(&fresh), Some(target.clone()));
    let tags: Vec<String> = host
        .tables
        .latest("t")
        .await
        .unwrap()
        .unwrap()
        .tags()
        .list()
        .await
        .unwrap()
        .into_keys()
        .collect();
    assert_eq!(tags, vec![ref_tag("fresh", fresh.version().version)]);
    let index = |h: &ProjectHost| {
        let c = h.catalog.clone();
        async move { c.logs().await.unwrap() }
    };
    assert_eq!(index(&host).await, vec![(path.into(), "n".into(), 1, 2)]);
    // A log refused whole stays out of the index.
    let late = "logs/n/2.fglog";
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 2,
        written: 0,
        entries: vec![],
        built: None,
    };
    fg_store::partitions::write_log(
        &host.store,
        late,
        footer,
        vec![(entry("stale", 1), refs()), (entry("fg.calls", 1), refs())],
    )
    .await
    .unwrap();
    let built = host
        .compact_log(
            late,
            None,
            |_, _, _| Err(Error::Planning("stale lease".into())),
            |_, _| fg_store::partitions::Rows::MayExist,
        )
        .await
        .unwrap();
    assert!(
        built
            .iter()
            .all(|b| matches!(b, fg_store::partitions::Built::Refused(_)))
    );
    assert_eq!(index(&host).await, vec![(path.into(), "n".into(), 1, 2)]);
    // A log the coordinator never built (it died first): the rebuild builds it, fenced
    // by the other logs (generation 1 is superseded by 2).
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 3,
        written: 0,
        entries: vec![],
        built: None,
    };
    let unbuilt = vec![(entry("fresh", 2), refs()), (entry("stale", 1), refs())];
    fg_store::partitions::write_log(&host.store, "logs/n/3.fglog", footer, unbuilt)
        .await
        .unwrap();
    let before = host.tables.latest("fresh").await.unwrap().unwrap();
    drop(host);
    std::fs::remove_file(dir.path().join("store/_catalog.sqlite")).unwrap();
    for f in ["_catalog.sqlite-wal", "_catalog.sqlite-shm"] {
        let _ = std::fs::remove_file(dir.path().join("store").join(f));
    }
    let (store, cache) = (
        dir.path().join("store").to_str().unwrap().to_string(),
        dir.path().join("cache"),
    );
    let open = || ProjectHost::open("p", &store, &cache, None, None, budget());
    let rebuilt = open().await.unwrap();
    assert_eq!(
        index(&rebuilt).await,
        vec![
            (path.into(), "n".into(), 1, 2),
            ("logs/n/3.fglog".into(), "n".into(), 1, 1)
        ]
    );
    let after = rebuilt.tables.latest("fresh").await.unwrap().unwrap();
    assert_eq!(after.version().version, before.version().version + 1);
    assert!(rebuilt.tables.latest("stale").await.unwrap().is_none());
    let version = |h: ProjectHost| async move {
        h.tables
            .latest("fresh")
            .await
            .unwrap()
            .unwrap()
            .version()
            .version
    };
    // A restart with its catalog builds an unbuilt log too, once.
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 5,
        written: 1,
        entries: vec![],
        built: None,
    };
    let unbuilt = vec![(entry("fresh", 2), refs())];
    fg_store::partitions::write_log(&rebuilt.store, "logs/n/5.fglog", footer, unbuilt)
        .await
        .unwrap();
    drop(rebuilt);
    let restarted = open().await.unwrap();
    assert_eq!(index(&restarted).await.len(), 3);
    assert_eq!(version(restarted).await, after.version().version + 1);
    let rebuilt = open().await.unwrap();
    let rebuilt_count = rebuilt.catalog.partitions(None).await.unwrap();
    assert_eq!(index(&rebuilt).await.len(), 3);
    assert_eq!(
        version(open().await.unwrap()).await,
        after.version().version + 1
    );

    // Cells of two leases in one entry go only if both are fresh; the fresh lease's
    // other entries go whatever its neighbour's fate.
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 4,
        written: 0,
        entries: vec![],
        built: None,
    };
    let both = fg_store::partitions::LogEntry {
        merged: vec![1],
        ..entry("merged", 2)
    };
    let writes = vec![(both, refs()), (entry("fg.calls", 2), refs())];
    fg_store::partitions::write_log(&rebuilt.store, "logs/n/4.fglog", footer, writes)
        .await
        .unwrap();
    let built = rebuilt
        .compact_log(
            "logs/n/4.fglog",
            None,
            |_, _, generation| match generation {
                2 => Ok(()),
                _ => Err(Error::Planning("stale lease".into())),
            },
            |_, _| fg_store::partitions::Rows::MayExist,
        )
        .await
        .unwrap();
    assert!(
        matches!(built[0], fg_store::partitions::Built::Refused(_))
            && matches!(built[1], fg_store::partitions::Built::Applied(Some(_))),
        "{built:?}"
    );
    assert!(rebuilt.tables.latest("merged").await.unwrap().is_none());

    // A restart with its catalog fences an unbuilt log by the catalog's leases: lease 3
    // was handed off.
    rebuilt
        .catalog
        .record_lease("job-1", 3, 0, 512, "n", "moved")
        .await
        .unwrap();
    let ranged = |table: &str, generation| fg_store::partitions::LogEntry {
        partitions: Some(PartitionRange {
            count: rebuilt_count,
            lo: 0,
            hi: 512,
        }),
        ..entry(table, generation)
    };
    let footer = |seq| fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq,
        written: seq as i64,
        entries: vec![],
        built: None,
    };
    let writes = vec![(ranged("moved", 3), refs())];
    fg_store::partitions::write_log(&rebuilt.store, "logs/n/6.fglog", footer(6), writes)
        .await
        .unwrap();
    // A log whose build fails stays failed: its entry bytes are not Arrow.
    let writes = vec![(entry("broken", 2), refs())];
    let written =
        fg_store::partitions::write_log(&rebuilt.store, "logs/n/7.fglog", footer(7), writes)
            .await
            .unwrap();
    let file = dir.path().join("store/logs/n/7.fglog");
    let mut bytes = std::fs::read(&file).unwrap();
    let e = &written.entries[0];
    bytes[e.offset as usize..(e.offset + e.len) as usize].fill(0xff);
    std::fs::write(&file, bytes).unwrap();
    assert!(
        rebuilt
            .compact_log(
                "logs/n/7.fglog",
                None,
                |_, _, _| Ok(()),
                |_, _| fg_store::partitions::Rows::MayExist
            )
            .await
            .is_err()
    );
    rebuilt.sealed().await;
    drop(rebuilt);
    let restarted = open().await.unwrap();
    restarted.sealed().await;
    assert!(restarted.tables.latest("moved").await.unwrap().is_none());
    assert!(restarted.tables.latest("broken").await.unwrap().is_none());
    let (sealed, _) = fg_store::partitions::read_footer(&restarted.store, "logs/n/6.fglog")
        .await
        .unwrap();
    assert!(matches!(
        sealed.built.as_deref(),
        Some([fg_store::partitions::Built::Refused(_)])
    ));
}

#[tokio::test]
async fn a_log_built_again_after_a_partial_build_writes_each_row_once() {
    build_again_after_a_partial_build(false).await;
    build_again_after_a_partial_build(true).await;
}

/// The coordinator died after a log's op cache and project table commits, before its
/// fg.calls commit and the seal; the next one opens the project with the catalog it
/// left (`catalog_kept`, before the project table's commit was recorded) or rebuilds it
/// from the store.
async fn build_again_after_a_partial_build(catalog_kept: bool) {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let (store_uri, cache) = (
        store.to_str().unwrap().to_string(),
        dir.path().join("cache"),
    );
    let open = || ProjectHost::open("p", &store_uri, &cache, None, None, budget());
    let host = open().await.unwrap();
    let rows = |from: i64| {
        let user = RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(from..from + 10)) as ArrayRef,
        )])
        .unwrap();
        with_system_columns(
            SystemColumns {
                ids: (from..from + 10).map(|i| format!("r{i}")).collect(),
                positions: (from..from + 10).map(|i| vec![i as u64]).collect(),
                job: Some("job-1".into()),
                parents: None,
                call: None,
            },
            &user,
        )
        .unwrap()
    };
    host.tables.append_rows("t", vec![rows(0)]).await.unwrap();
    let records = || {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(0..5)) as ArrayRef,
        )])
        .unwrap()
    };
    let entry = |table: &str| fg_store::partitions::LogEntry {
        job: "job-1".into(),
        generation: 1,
        merged: vec![],
        table: table.into(),
        kind: String::new(),
        partitions: None,
        rows: 0,
        offset: 0,
        len: 0,
        predicate: None,
        ..Default::default()
    };
    let mut writes = Vec::new();
    for (table, w) in [
        ("cache:op", fg_store::partitions::Write::Append(records())),
        ("fg.calls", fg_store::partitions::Write::Append(records())),
        ("t", fg_store::partitions::Write::Append(rows(10))),
    ] {
        for (w, _) in fg_store::partitions::prepare(&host.tables, table, vec![w])
            .await
            .unwrap()
        {
            writes.push((entry(table), w));
        }
    }
    assert!(matches!(
        writes[2].1,
        fg_store::partitions::Write::Prepared(_)
    ));
    let footer = fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 7,
        written: 7,
        entries: vec![],
        built: None,
    };
    let path = "logs/n/00000000000000000007.fglog";
    fg_store::partitions::write_log(&host.store, path, footer, writes)
        .await
        .unwrap();
    let unbuilt = std::fs::read(store.join(path)).unwrap();
    host.catalog.ensure_table("t", "op_output").await.unwrap();
    host.catalog.checkpoint().await.unwrap();
    let catalog = std::fs::read(store.join("_catalog.sqlite")).unwrap();
    host.compact_log(
        path,
        None,
        |_, _, _| Ok(()),
        |_, _| fg_store::partitions::Rows::MayExist,
    )
    .await
    .unwrap();
    // The coordinator dies before its seal: the seal written after the reply is undone.
    host.sealed().await;
    drop(host);
    std::fs::write(store.join(path), unbuilt).unwrap();
    std::fs::remove_dir_all(store.join("system/calls.lance")).unwrap();
    for f in [
        "_catalog.sqlite",
        "_catalog.sqlite-wal",
        "_catalog.sqlite-shm",
    ] {
        let _ = std::fs::remove_file(store.join(f));
    }
    if catalog_kept {
        std::fs::write(store.join("_catalog.sqlite"), catalog).unwrap();
    }
    let host = open().await.unwrap();
    let count = |table: &'static str| {
        let tables = host.tables.clone();
        async move {
            let ds = tables.latest(table).await.unwrap().unwrap();
            ds.count_rows(None).await.unwrap()
        }
    };
    assert_eq!(count("cache:op").await, 5);
    assert_eq!(count("fg.calls").await, 5);
    assert_eq!(count("t").await, 20);
    let t = host.tables.latest_version("t").await.unwrap().unwrap();
    assert_eq!(host.catalog.commits_of("t", t).await.unwrap(), 1);
    host.sealed().await;
    let (sealed, _) = fg_store::partitions::read_footer(&host.store, path)
        .await
        .unwrap();
    let built = sealed.built.unwrap();
    assert!(
        built.len() == 3
            && built
                .iter()
                .all(|b| matches!(b, fg_store::partitions::Built::Applied(Some(_)))),
        "{built:?}"
    );
}

#[tokio::test]
async fn logs_built_at_once_append_once_and_once_when_built_again() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    let (store_uri, cache) = (
        store.to_str().unwrap().to_string(),
        dir.path().join("cache"),
    );
    let open = || ProjectHost::open("p", &store_uri, &cache, None, None, budget());
    let host = open().await.unwrap();
    let records = || {
        RecordBatch::try_from_iter([(
            "x",
            Arc::new(Int64Array::from_iter_values(0..5)) as ArrayRef,
        )])
        .unwrap()
    };
    let entry = |table: &str| fg_store::partitions::LogEntry {
        job: "job-1".into(),
        generation: 1,
        merged: vec![],
        table: table.into(),
        kind: String::new(),
        partitions: None,
        rows: 0,
        offset: 0,
        len: 0,
        predicate: None,
        ..Default::default()
    };
    let mut paths = Vec::new();
    for node in ["a", "b"] {
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: node.into(),
            seq: 1,
            written: 1,
            entries: vec![],
            built: None,
        };
        let path = format!("logs/{node}/00000000000000000001.fglog");
        let writes = vec![
            (
                entry("cache:op"),
                fg_store::partitions::Write::Append(records()),
            ),
            (
                entry("fg.calls"),
                fg_store::partitions::Write::Append(records()),
            ),
        ];
        fg_store::partitions::write_log(&host.store, &path, footer, writes)
            .await
            .unwrap();
        paths.push((path.clone(), std::fs::read(store.join(&path)).unwrap()));
    }
    let (fresh, rows_are) = (
        |_: &str, _: &str, _| Ok(()),
        |_: &str, _: &str| fg_store::partitions::Rows::MayExist,
    );
    let (a, b) = futures::future::join(
        host.compact_log(&paths[0].0, None, fresh, rows_are),
        host.compact_log(&paths[1].0, None, fresh, rows_are),
    )
    .await;
    host.sealed().await;
    // The first log commits at once; the other's rows go in the next commit (or the same,
    // when they came before it started).
    let (a, b) = (a.unwrap(), b.unwrap());
    let versions: Vec<u64> = a
        .iter()
        .chain(&b)
        .map(|built| match built {
            fg_store::partitions::Built::Applied(Some(v)) => *v,
            other => panic!("{other:?}"),
        })
        .collect();
    assert!(versions.iter().all(|v| (1..=2).contains(v)), "{versions:?}");
    let last = *versions.iter().max().unwrap();
    drop(host);
    // The coordinator died before sealing either log.
    for (path, unbuilt) in &paths {
        std::fs::write(store.join(path), unbuilt).unwrap();
    }
    for f in [
        "_catalog.sqlite",
        "_catalog.sqlite-wal",
        "_catalog.sqlite-shm",
    ] {
        let _ = std::fs::remove_file(store.join(f));
    }
    let host = open().await.unwrap();
    for table in ["cache:op", "fg.calls"] {
        let ds = host.tables.latest(table).await.unwrap().unwrap();
        assert_eq!(ds.count_rows(None).await.unwrap(), 10, "{table}");
        assert!(ds.version().version <= last, "{table}");
    }
}

#[tokio::test]
async fn tables_are_compacted_as_logs_append_to_them() {
    let dir = tempfile::tempdir().unwrap();
    let host = ProjectHost::open(
        "p",
        dir.path().join("store").to_str().unwrap(),
        &dir.path().join("cache"),
        None,
        None,
        budget(),
    )
    .await
    .unwrap();
    // A system table, and a project table a job's rows go to.
    let tables = ["fg.tracebacks", "nums"];
    for i in 0..fg_store::tables::COMPACT_AFTER as i64 * 2 {
        let table = tables[i as usize % 2];
        let rows = RecordBatch::try_from_iter([
            (
                "_id",
                Arc::new(StringArray::from(vec![format!("r{i}")])) as ArrayRef,
            ),
            ("x", Arc::new(Int64Array::from(vec![i])) as ArrayRef),
        ])
        .unwrap();
        let entry = fg_store::partitions::LogEntry {
            job: "job-1".into(),
            generation: 1,
            merged: vec![],
            table: table.into(),
            kind: String::new(),
            partitions: None,
            rows: 0,
            offset: 0,
            len: 0,
            predicate: None,
            ..Default::default()
        };
        let footer = fg_store::partitions::LogFooter {
            format: 1,
            project: "p".into(),
            node: "n".into(),
            seq: i as u64,
            written: 0,
            entries: vec![],
            built: None,
        };
        let path = format!("logs/n/{i}.fglog");
        let writes = vec![(entry, fg_store::partitions::Write::Append(rows))];
        fg_store::partitions::write_log(&host.store, &path, footer, writes)
            .await
            .unwrap();
        host.compact_log(
            &path,
            None,
            |_, _, _| Ok(()),
            |_, _| fg_store::partitions::Rows::MayExist,
        )
        .await
        .unwrap();
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    for table in tables {
        loop {
            let ds = host.tables.latest(table).await.unwrap().unwrap();
            // Fragments the `_id` index covers and those it does not compact apart.
            if ds.get_fragments().len() < 16 {
                assert_eq!(
                    ds.count_rows(None).await.unwrap(),
                    fg_store::tables::COMPACT_AFTER as usize
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{table} not compacted"
            );
            tokio::task::yield_now().await;
        }
    }
}

#[test]
fn the_logs_fence_a_superseded_lease() {
    let range = |lo, hi| {
        Some(PartitionRange {
            count: 1024,
            lo,
            hi,
        })
    };
    let entry = |job: &str, generation, partitions| fg_store::partitions::LogEntry {
        job: job.into(),
        generation,
        merged: vec![],
        table: "t".into(),
        kind: String::new(),
        partitions,
        rows: 0,
        offset: 0,
        len: 0,
        predicate: None,
        ..Default::default()
    };
    let footer = |entries| fg_store::partitions::LogFooter {
        format: 1,
        project: "p".into(),
        node: "n".into(),
        seq: 0,
        written: 0,
        entries,
        built: None,
    };
    let logs = [
        // The job's own generation 1; leases 2 and 3; lease 2's range handed off as 4.
        footer(vec![entry("j", 1, None), entry("j", 2, range(0, 512))]),
        footer(vec![entry("j", 3, range(512, 1024))]),
        footer(vec![entry("j", 4, range(0, 512)), entry("k", 9, None)]),
    ];
    let s = Superseded::of(logs.iter());
    assert!(s.check("j", 2).is_err(), "handed off: 4 holds its range");
    for fresh in [1, 3, 4] {
        assert!(s.check("j", fresh).is_ok(), "generation {fresh}");
    }
    // Another job's generations, and generations no entry names, fence nothing.
    assert!(s.check("k", 9).is_ok() && s.check("j", 7).is_ok());
    // The job leased again as a whole: its old generation goes.
    let again = [
        footer(vec![entry("j", 1, None)]),
        footer(vec![entry("j", 5, None)]),
    ];
    assert!(Superseded::of(again.iter()).check("j", 1).is_err());
}
