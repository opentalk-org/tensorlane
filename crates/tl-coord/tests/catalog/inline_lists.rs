use super::*;
use arrow_array::{
    ListArray,
    builder::{BinaryBuilder, ListBuilder},
};

type Row = Option<Vec<Option<Blob>>>;

fn lists(block: Block, descriptor: [u8; 52]) -> Vec<Row> {
    let values = cells(block, descriptor);
    vec![Some(values[..2].to_vec()), None, Some(Vec::new()), Some(values[2..].to_vec()), Some(vec![None])]
}

fn nested(offset: i64, rows: &[Row], block: Block) -> RecordBatch {
    let ids = Int64Array::from_iter_values(offset..offset + rows.len() as i64);
    let payload: ArrayRef = if block == Inline {
        let mut list = ListBuilder::new(BinaryBuilder::new());
        for row in rows {
            for item in row.iter().flatten() {
                match item {
                    None => list.values().append_null(),
                    Some(Blob::Inline(bytes)) => list.values().append_value(bytes),
                    _ => panic!(),
                }
            }
            list.append(row.is_some());
        }
        Arc::new(list.finish())
    } else {
        let mut list = ListBuilder::new(FixedSizeBinaryBuilder::new(52));
        for row in rows {
            for item in row.iter().flatten() {
                match item {
                    None => list.values().append_null(),
                    Some(Blob::Descriptor(file)) => list.values().append_value(file).unwrap(),
                    _ => panic!(),
                }
            }
            list.append(row.is_some());
        }
        Arc::new(list.finish())
    };
    RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef), ("payload", payload)]).unwrap()
}

async fn inspect(
    project: &Project<Local>,
    store: &Store<Local>,
    expected: &[Row],
    mixed: bool,
    field: &str,
) -> Check {
    let caller = Caller { store: store.store().clone(), principal: "owner".into() };
    let statement = format!(r#"SELECT {field} FROM "flow.tlane:clips""#);
    let query = tl_api::Query { statement, parameters: Default::default() };
    let requests = store.traffic().requests;
    let mut stream = project.sql(&caller, "main".into(), query).await?;
    let schema = stream.batches().schema().clone();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(store.traffic().requests, requests);
    eprint!("  {field} bound to {}. ", schema.field(0).data_type());
    let mut seen = 0;
    while let Some(data) = stream.batches().try_next().await? {
        assert_eq!(data.schema(), schema);
        let array = data.column(0);
        eprint!("{} rows. ", array.len());
        for i in 0..data.num_rows() {
            match field {
                "payload" => {
                    assert!(schema.field(0).is_nullable());
                    let arr = array.as_any().downcast_ref::<ListArray>().unwrap();
                    let row = &expected[seen];
                    assert_eq!(arr.is_valid(i), row.is_some());
                    let range = &arr.value_offsets()[i..=i + 1];
                    assert_eq!((range[1] - range[0]) as usize, row.as_ref().map_or(0, Vec::len));
                    let items = arr.value(i);
                    for (n, item) in row.iter().flatten().enumerate() {
                        check_cell(&items, n, item.as_ref(), mixed)?;
                    }
                }
                "payload IS NULL" => {
                    let arr = array.as_any().downcast_ref::<BooleanArray>().unwrap();
                    assert!(arr.is_valid(i));
                    assert_eq!(arr.value(i), expected[seen].is_none());
                }
                "id" | "count(*)" => {
                    let arr = array.as_any().downcast_ref::<Int64Array>().unwrap();
                    assert!(arr.is_valid(i));
                    assert_eq!(arr.value(i), if field == "id" { seen } else { expected.len() } as i64);
                }
                _ => panic!(),
            }
            seen += 1;
        }
    }
    assert_eq!(seen, if field == "count(*)" { 1 } else { expected.len() });
    Ok(())
}

async fn exercise_lists(blocks: &[Block]) -> Result<()> {
    let (storage, mut store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    let Blob::Descriptor(file) = store.blobs(&[vec![0xb6u8; 1 << 20].into()]).await?[0] else { panic!() };
    let mut expected = Vec::new();
    let mut rows = Vec::new();
    for &block in blocks {
        let data = lists(block, file);
        rows.push(nested(expected.len() as i64, &data, block));
        expected.extend(data);
    }
    publish_blobs(&store, &dir, "id: int, payload: list[blob?]?", &rows).await?;
    let head = store.head("main")?.expected;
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
        eprintln!("lists {blocks:?} reopened={reopen}");
        for field in ["count(*)", "id", "payload IS NULL", "payload"] {
            let before = store.traffic();
            let result = inspect(&project, &store, &expected, blocks.len() == 2, field).await;
            let after = store.traffic();
            let gets = after.gets - before.gets;
            let bytes = after.bytes_read - before.bytes_read;
            eprintln!("{gets} GET, {bytes} B. {result:?}");
            assert_eq!(gets, after.requests - before.requests);
            assert!(bytes < 1 << 20);
            if field == "count(*)" {
                assert_eq!(gets, 0);
            } else if result.is_ok() {
                assert_eq!(gets as usize, blocks.len());
            }
            if let Err(e) = result {
                errors.push((reopen, field, e));
            }
        }
        assert_eq!(store.stats().writes, writes);
        assert_eq!(store.head("main")?.expected, head);
    }
    assert!(errors.is_empty(), "{errors:?}");
    Ok(())
}

#[tokio::test]
async fn single_inline() -> Result<()> {
    exercise_lists(&[Inline]).await
}

#[tokio::test]
async fn single_descriptor() -> Result<()> {
    exercise_lists(&[Descriptor]).await
}

#[tokio::test]
async fn first_descriptor() -> Result<()> {
    exercise_lists(&[Descriptor, Inline]).await
}

#[tokio::test]
async fn first_inline() -> Result<()> {
    exercise_lists(&[Inline, Descriptor]).await
}
