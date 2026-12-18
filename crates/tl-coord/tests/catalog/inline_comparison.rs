use super::*;

const TABLE: &str = r#""flow.tlane:clips""#;

async fn projection(
    project: &Project<Local>,
    store: &Store<Local>,
    raw: &[Option<Blob>],
    file: &[Option<Blob>],
) -> Check {
    let caller = Caller { store: store.store().clone(), principal: "owner".into() };
    let statement = format!("SELECT raw, file FROM {TABLE}");
    let query = tl_api::Query { statement, parameters: Default::default() };
    let before = store.traffic().requests;
    let mut result = project.sql(&caller, "main".into(), query).await?;
    assert_eq!(store.traffic().requests, before);
    let schema = result.batches().schema().clone();
    assert_eq!(schema.fields().len(), 2);
    let mut n = 0;
    while let Some(data) = result.batches().try_next().await? {
        assert_eq!(data.schema(), schema);
        for i in 0..data.num_rows() {
            check_cell(data.column(0), i, raw[n].as_ref(), false)?;
            check_cell(data.column(1), i, file[n].as_ref(), false)?;
            n += 1;
        }
    }
    assert_eq!(n, 4);
    Ok(())
}

type Pair = (i64, Option<i64>);

async fn compare(project: &Project<Local>, store: &Store<Local>, statement: String, want: &[Pair]) -> Check {
    let caller = Caller { store: store.store().clone(), principal: "owner".into() };
    let query = tl_api::Query { statement, parameters: Default::default() };
    let before = store.traffic().requests;
    let mut result = project.sql(&caller, "main".into(), query).await?;
    assert_eq!(store.traffic().requests, before);
    let schema = result.batches().schema().clone();
    assert_eq!(schema.fields().len(), 2);
    let mut got = Vec::new();
    while let Some(data) = result.batches().try_next().await? {
        assert_eq!(data.schema(), schema);
        let left = data.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let right = data.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for (l, r) in left.iter().zip(right.iter()) {
            got.push((l.unwrap(), r));
        }
    }
    eprint!("got {got:?}. ");
    if got != want {
        return Err(format!("expected {want:?}").into());
    }
    Ok(())
}

async fn exercise(join: bool) -> Result<()> {
    let (storage, mut store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    let Blob::Descriptor(d) = store.blobs(&[vec![0xb6u8; 1 << 20].into()]).await?[0] else { panic!() };
    let raw = vec![
        Some(Blob::Inline(d.to_vec().into())),
        None,
        Some(Blob::Inline(Vec::new().into())),
        Some(Blob::Inline(vec![0xa7; 65536].into())),
    ];
    let file = vec![Some(Blob::Descriptor(d)), None, Some(Blob::Descriptor(d)), None];
    let r = batch(0, &raw);
    let f = batch(0, &file);
    let input = RecordBatch::try_from_iter([
        ("id", r.column(0).clone()),
        ("raw", r.column(1).clone()),
        ("file", f.column(1).clone()),
    ])
    .unwrap();
    publish_blobs(&store, &dir, "id: int, raw: blob?, file: blob?", &[input]).await?;
    let head = store.head("main")?.expected;
    let present = vec![(0, Some(0)), (2, Some(2)), (3, Some(3))];
    let scenarios = if join {
        vec![
            ("JOIN", "a.raw = b.raw", present.clone()),
            ("JOIN", "a.file = b.file", vec![(0, Some(0)), (0, Some(2)), (2, Some(0)), (2, Some(2))]),
            ("JOIN", "a.raw = b.file", vec![]),
            ("JOIN", "a.file = b.raw", vec![]),
            ("LEFT JOIN", "a.raw = b.file", vec![(0, None), (1, None), (2, None), (3, None)]),
        ]
    } else {
        vec![
            ("WHERE", "raw = raw", present.clone()),
            ("WHERE", "file = file", vec![(0, Some(0)), (2, Some(2))]),
            ("WHERE", "raw = file", vec![]),
            ("WHERE", "file = raw", vec![]),
            ("WHERE", "raw <> file", vec![(0, Some(0)), (2, Some(2))]),
            ("WHERE", "raw IS DISTINCT FROM file", present),
        ]
    };
    let mut errors = Vec::new();
    for reopen in [false, true] {
        if reopen {
            drop(store);
            let (objects, _) = Local::open(storage.path().join("objects"), 4, 128 << 20)?;
            store = Store::open(storage.path().join("catalog"), objects)?;
        }
        let project = Project::new(store.clone(), dir.clone(), storage.path().to_path_buf())?
            .with_query_node(crate::query_worker()?);
        let writes = store.stats().writes;
        let before = store.traffic();
        projection(&project, &store, &raw, &file).await.unwrap();
        eprintln!(
            "projection reopened={reopen}, {} GET, {} B",
            store.traffic().gets - before.gets,
            store.traffic().bytes_read - before.bytes_read
        );
        assert!(store.traffic().bytes_read - before.bytes_read < 1 << 20);
        for (op, predicate, expected) in &scenarios {
            let statement = if join {
                format!(
                    "SELECT a.id AS l, b.id AS r FROM {TABLE} a {op} {TABLE} b ON {predicate} ORDER BY l, r"
                )
            } else {
                format!("SELECT id AS l, id AS r FROM {TABLE} WHERE {predicate} ORDER BY l, r")
            };
            let before = store.traffic();
            eprint!("  {op} {predicate}. ");
            let result = compare(&project, &store, statement, expected).await;
            let after = store.traffic();
            let gets = after.gets - before.gets;
            let bytes = after.bytes_read - before.bytes_read;
            eprintln!("{gets} GET, {bytes} B. {result:?}");
            assert_eq!(gets, after.requests - before.requests);
            assert!(bytes < 1 << 20);
            if let Err(e) = result {
                errors.push((reopen, op, predicate, e));
            }
        }
        assert_eq!(store.stats().writes, writes);
        assert_eq!(store.head("main")?.expected, head);
    }
    assert!(errors.is_empty(), "{errors:?}");
    Ok(())
}

#[tokio::test]
async fn compare_columns() -> Result<()> {
    exercise(false).await
}

#[tokio::test]
async fn join_columns() -> Result<()> {
    exercise(true).await
}
