use super::*;
use arrow_array::{
    Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Int64Array, StructArray,
    builder::FixedSizeBinaryBuilder,
};
use futures::TryStreamExt;
use tl_store::Blob;

#[derive(Clone, Copy, PartialEq, Debug)]
enum Block {
    Inline,
    Descriptor,
    MovedHint,
}

use Block::*;

fn cells(block: Block, descriptor: [u8; 52]) -> Vec<Option<Blob>> {
    match block {
        Inline => vec![
            Some(Blob::Inline(Vec::new().into())),
            None,
            // Width and even membership in the location index do not prove this is a descriptor.
            Some(Blob::Inline(descriptor.to_vec().into())),
            Some(Blob::Inline(vec![0xa7; 65536].into())),
        ],
        Descriptor => vec![Some(Blob::Descriptor(descriptor)), None, Some(Blob::Descriptor(descriptor))],
        MovedHint => {
            let mut relocated = descriptor;
            relocated[32..44].fill(0);
            assert_ne!(relocated, descriptor);
            eprintln!("physical descriptor {descriptor:?} and changed hint {relocated:?}");
            vec![Some(Blob::Descriptor(descriptor)), None, Some(Blob::Descriptor(relocated))]
        }
    }
}

fn batch(offset: i64, data: &[Option<Blob>]) -> RecordBatch {
    let ids = Int64Array::from_iter_values(offset..offset + data.len() as i64);
    let payload: ArrayRef = match data[0] {
        Some(Blob::Inline(_)) => Arc::new(BinaryArray::from_iter(data.iter().map(|value| match value {
            Some(Blob::Inline(bytes)) => Some(bytes.as_ref()),
            None => None,
            _ => panic!(),
        }))),
        _ => {
            let mut array = FixedSizeBinaryBuilder::new(52);
            for item in data {
                match item {
                    Some(Blob::Descriptor(d)) => array.append_value(d).unwrap(),
                    None => array.append_null(),
                    _ => panic!(),
                }
            }
            Arc::new(array.finish())
        }
    };
    RecordBatch::try_from_iter([("id", Arc::new(ids) as ArrayRef), ("payload", payload)]).unwrap()
}

async fn publish_blobs(
    store: &Store<Local>,
    dir: &std::path::Path,
    declaration: &str,
    rows: &[RecordBatch],
) -> Result<TargetPort> {
    publish_blob_views(store, dir, declaration, rows, "").await
}

async fn publish_blob_views(
    store: &Store<Local>,
    dir: &std::path::Path,
    declaration: &str,
    rows: &[RecordBatch],
    views: &str,
) -> Result<TargetPort> {
    fs::write(dir.join("flow.tlane"), format!("external clips: {{ {declaration} }}\n{views}")).unwrap();
    let mut repo = GitRepository::open(dir)?;
    let source = repo.working_tree(&Map::new())?;
    let git = repo.capture(
        &source,
        Capture { run: "initial".into(), message: "recorded blobs".into(), deps_overridden: false },
    )?;
    let compiled = tl_lang::Frontend::new(tl_sql::validate_view).compile_proposal(&source)?;
    let table = &compiled.names.tables["flow.tlane:clips"];
    let target = table.row.target();
    let root = store.ingest(&target.node, &table.schema, &rows[0]).await?;
    store.put_source(&store.head("main")?, &target.node, &root)?;
    for extra in &rows[1..] {
        store.edit(store.head("main")?, target.clone(), Edit::Append(extra.clone())).await?;
    }
    let head = store.head("main")?;
    store.begin_run(&head, &git, head.expected.clone(), None)?;
    let manifest = CommitManifest {
        nodes: store.snapshot("main")?.nodes,
        targets: vec![target.clone()],
        git,
        parent: head.expected.clone(),
        eviction_epoch: head.eviction_epoch,
        branch: "main".into(),
        status: "complete".into(),
        ..Default::default()
    };
    assert!(matches!(store.publish(head, manifest).await?, Publication::Advanced(_)));
    Ok(target)
}

type Check = std::result::Result<(), Box<dyn std::error::Error>>;

fn check_cell(array: &ArrayRef, index: usize, expected: Option<&Blob>, mixed: bool) -> Check {
    assert_eq!(array.is_null(index), expected.is_none());
    let value = if mixed {
        let pair = array.as_any().downcast_ref::<StructArray>().ok_or("missing mixed blob struct")?;
        assert_eq!(pair.column_names(), ["inline", "descriptor"]);
        assert!(pair.fields().iter().all(|f| f.is_nullable()));
        let inline = pair.column(0);
        let descriptor = pair.column(1);
        assert!(inline.as_any().is::<BinaryArray>());
        assert_eq!(descriptor.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value_length(), 52);
        let raw = matches!(expected, Some(Blob::Inline(_)));
        assert_eq!(inline.is_valid(index), raw);
        assert_eq!(descriptor.is_valid(index), matches!(expected, Some(Blob::Descriptor(_))));
        if raw { inline } else { descriptor }
    } else {
        array
    };
    match expected {
        None => (),
        Some(Blob::Inline(bytes)) => {
            let raw = value.as_any().downcast_ref::<BinaryArray>().unwrap();
            assert_eq!(raw.value(index), bytes.as_ref());
        }
        Some(Blob::Descriptor(bytes)) => {
            let file = value.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
            let observed = file.value(index);
            assert_eq!(&observed[..32], &bytes[..32]);
            assert_eq!(&observed[44..], &bytes[44..]);
            if observed[32..44] != bytes[32..44] {
                return Err(
                    format!("hint {:?}, current location {:?}", &observed[32..44], &bytes[32..44]).into()
                );
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn projection_remaps_inline_layout_and_removes_hidden_blob_metadata() -> Check {
    for mixed in [false, true] {
        let (storage, store) = catalog();
        let root = tempfile::tempdir()?;
        let dir = tl_repo::init(root.path())?;
        let mut expected = cells(Inline, [0x73; 52]);
        let mut pages = vec![batch(0, &expected)];
        if mixed {
            let descriptors = store.blobs(&[vec![1u8; 65537].into()]).await?;
            let Blob::Descriptor(file) = descriptors[0] else { panic!() };
            let second = cells(Descriptor, file);
            pages.push(batch(expected.len() as i64, &second));
            expected.extend(second);
        }
        let views = "let visible = clips pick {payload}\nlet ids = clips omit {payload}\n";
        publish_blob_views(&store, &dir, "id: int, payload: blob?", &pages, views).await?;
        let project = Project::new(store.clone(), dir, storage.path().to_path_buf())?
            .with_query_node(crate::query_worker()?);
        let caller = Caller { store: store.store().clone(), principal: "owner".into() };
        for name in ["ids", "visible"] {
            let statement = format!(r#"SELECT * FROM "flow.tlane:{name}""#);
            let request = tl_api::Query { statement, parameters: Default::default() };
            let before = store.traffic();
            let mut query = project.sql(&caller, "main".into(), request).await?;
            assert_eq!(store.traffic().requests, before.requests);
            let mut seen = 0;
            while let Some(page) = query.batches().try_next().await? {
                assert_eq!(page.num_columns(), 1);
                for i in 0..page.num_rows() {
                    if name == "visible" {
                        check_cell(page.column(0), i, expected[seen].as_ref(), mixed)?;
                    } else {
                        assert_eq!(
                            page.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(i),
                            seen as i64
                        );
                    }
                    seen += 1;
                }
            }
            assert_eq!(seen, expected.len());
            if name == "ids" {
                // One omitted inline value alone occupies 65,536 bytes.
                assert!(store.traffic().bytes_read - before.bytes_read < 65536);
            }
        }
    }
    Ok(())
}

async fn check(
    project: &Project<Local>,
    store: &Store<Local>,
    field: &str,
    expected: &[Option<Blob>],
    blocks: &[Block],
    first_id: i64,
) -> Check {
    let before = store.traffic().requests;
    let caller = Caller { store: store.store().clone(), principal: "owner".into() };
    let statement = format!(r#"SELECT {field} FROM "flow.tlane:clips""#);
    let query = tl_api::Query { statement, parameters: Default::default() };
    let mut stream = project.sql(&caller, "main".into(), query).await?;
    assert_eq!(store.traffic().requests, before, "binding {field}");
    let schema = stream.batches().schema().clone();
    assert_eq!(schema.fields().len(), 1);
    eprint!("  {field} bound to {}. ", schema.field(0).data_type());
    let mut seen = 0;
    while let Some(data) = stream.batches().try_next().await? {
        assert_eq!(data.schema(), schema);
        let array = data.column(0);
        eprint!("{} rows. ", array.len());
        for i in 0..data.num_rows() {
            match field {
                "payload" => {
                    let col = schema.field(0);
                    assert!(col.is_nullable());
                    assert_eq!(col.metadata()["tensorlane.type"], r#""Blob""#);
                    check_cell(array, i, expected[seen].as_ref(), blocks.len() == 2)?;
                }
                "payload IS NULL" => {
                    let values = array.as_any().downcast_ref::<BooleanArray>().unwrap();
                    assert!(values.is_valid(i));
                    assert_eq!(values.value(i), expected[seen].is_none());
                }
                other => {
                    let values = array.as_any().downcast_ref::<Int64Array>().unwrap();
                    assert!(values.is_valid(i));
                    let target = match other {
                        "id" => first_id + seen as i64,
                        "count(*)" => expected.len() as i64,
                        "count(DISTINCT payload)" => {
                            3 * i64::from(blocks.contains(&Inline))
                                + i64::from(blocks.contains(&Descriptor) || blocks.contains(&MovedHint))
                        }
                        _ => panic!(),
                    };
                    if values.value(i) != target {
                        return Err(format!("{field} returned {}, expected {target}", values.value(i)).into());
                    }
                }
            }
            seen += 1;
        }
    }
    assert_eq!(seen, if field.starts_with("count(") { 1 } else { expected.len() });
    Ok(())
}

async fn exercise(blocks: &[Block], delete: Option<usize>) -> Result<()> {
    let (storage, mut store) = catalog();
    let root = tempfile::tempdir().unwrap();
    let dir = tl_repo::init(root.path())?;
    let body = vec![0xb6u8; 1 << 20];
    let packed = store.blobs(&[vec![1u8; 65537].into(), body.clone().into()]).await?;
    let Blob::Descriptor(file) = packed[1] else { panic!() };
    let mut expected = Vec::new();
    let mut rows = Vec::new();
    for &block in blocks {
        let data = cells(block, file);
        rows.push(batch(expected.len() as i64, &data));
        expected.extend(data);
    }
    let declaration =
        if delete.is_some() { "key id: int, payload: blob?" } else { "id: int, payload: blob?" };
    let target = publish_blobs(&store, &dir, declaration, &rows).await?;
    let mut first_id = 0;
    let mut live = blocks.to_vec();
    if let Some(i) = delete {
        let keys = rows[i].project(&[0]).unwrap();
        store.edit(store.head("main")?, target, Edit::DeleteKeys(keys)).await?;
        eprintln!("deleted block {i} from {blocks:?}");
        live.remove(i);
        expected = cells(live[0], file);
        if i == 0 {
            first_id = rows[0].num_rows() as i64;
        }
    }
    if blocks == [MovedHint] {
        // Recall from this catalog and verify the actual payload before taking SQL counters.
        let current = store.blobs(&[body.clone().into()]).await?;
        assert_eq!(current[0], packed[1]);
        assert_ne!(&file[40..44], &[0; 4]);
        for item in expected.iter().flatten() {
            assert_eq!(store.read_blob(item).await?.as_ref(), body.as_slice());
        }
        expected[2] = Some(current[0].clone());
    }
    let blocks = live.as_slice();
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
        eprintln!("{blocks:?} reopened={reopen}");
        let writes = store.stats().writes;
        for field in ["count(*)", "id", "payload IS NULL", "payload", "count(DISTINCT payload)"] {
            let before = store.traffic();
            let result = check(&project, &store, field, &expected, blocks, first_id).await;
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
async fn descriptor_only() -> Result<()> {
    exercise(&[Descriptor], None).await
}

#[tokio::test]
async fn inline_only() -> Result<()> {
    exercise(&[Inline], None).await
}

#[tokio::test]
async fn append_descriptor_to_inline() -> Result<()> {
    exercise(&[Inline, Descriptor], None).await
}

#[tokio::test]
async fn append_inline_to_descriptor() -> Result<()> {
    exercise(&[Descriptor, Inline], None).await
}

#[tokio::test]
async fn physical_hints_preserve_sql_blob_equality() -> Result<()> {
    exercise(&[MovedHint], None).await
}

#[tokio::test]
async fn delete_trailing_inline() -> Result<()> {
    exercise(&[Descriptor, Inline], Some(1)).await
}

#[tokio::test]
async fn delete_leading_inline() -> Result<()> {
    exercise(&[Inline, Descriptor], Some(0)).await
}

#[tokio::test]
async fn delete_trailing_descriptors() -> Result<()> {
    exercise(&[Inline, Descriptor], Some(1)).await
}

#[tokio::test]
async fn delete_leading_descriptors() -> Result<()> {
    exercise(&[Descriptor, Inline], Some(0)).await
}

#[path = "inline_lists.rs"]
mod lists;

#[path = "inline_comparison.rs"]
mod comparison;
