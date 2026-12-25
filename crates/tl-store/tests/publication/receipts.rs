use super::{git, store};
use arrow_array::{
    ArrayRef, BinaryArray, RecordBatch,
    builder::{FixedSizeBinaryBuilder, ListBuilder},
};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result, Set};
use tl_graph::{ComputeShape, Field, TargetPort, TypeSpec};
use tl_pack::{ArtifactReader, ArtifactWriter, Blob};
use tl_storage::Local;
use tl_store::{Retirement, Store};
use tl_work::{Coverage, Destination, Scan, UnitKey, UnitReceipt};

#[path = "../../../tl-graph/tests/support/numbers.rs"]
mod numbers;

fn ancestors(db: &rusqlite::Connection, key: &str) -> Set<String> {
    let mut query = db
        .prepare(
            "WITH RECURSIVE reach(artifact) AS (
         SELECT ?1 UNION SELECT substr(id, length(artifact)+2)
         FROM links JOIN reach ON substr(id, 1, length(artifact)+1) = artifact || ':'
         ) SELECT artifact FROM reach WHERE artifact != ?1",
        )
        .unwrap();
    query.query_map([key], |r| r.get(0)).unwrap().map(|r| r.unwrap()).collect()
}

async fn check(ty: TypeSpec, rows: u64) -> Result<()> {
    let (dir, s) = store();
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let schema = vec![Field::new("value", ty.clone())];
    op.outputs.insert(String::new(), schema.clone());
    let dest = || Destination {
        output: TargetPort { node: op.id.clone(), port: None },
        unit: UnitKey::Chunk("chunk".into()),
    };
    let mut keys = Vec::new();
    let expected = if rows == 0 {
        None
    } else {
        let value: ArrayRef = if ty == TypeSpec::Bytes {
            Arc::new(BinaryArray::from_iter_values([b"ordinary bytes"]))
        } else {
            let blobs = s.blobs(&[vec![1; 65537].into(), vec![2; 65537].into()]).await?;
            let [Blob::Descriptor(d), Blob::Descriptor(hidden)] = blobs[..] else { panic!() };
            for v in [d, hidden] {
                keys.push(v[..32].iter().map(|b| format!("{b:02x}")).collect::<String>());
            }
            if rows == 3 {
                let mut b = ListBuilder::new(FixedSizeBinaryBuilder::new(52));
                b.values().append_value(hidden).unwrap();
                b.append(true);
                b.values().append_value(d).unwrap();
                b.values().append_null();
                b.values().append_value(d).unwrap();
                b.append(true);
                b.append(false);
                b.append(true);
                Arc::new(b.finish().slice(1, 3))
            } else {
                let mut b = FixedSizeBinaryBuilder::new(52);
                b.append_value(d).unwrap();
                if rows == 2 {
                    b.append_null();
                }
                Arc::new(b.finish())
            }
        };
        Some(RecordBatch::try_from_iter([("value", value)]).unwrap())
    };
    let head = s.head("main")?;
    s.begin_run(&head, &git("save"), head.expected.clone(), None)?;
    let writer = s.tables().dense_writer("save", &dest(), schema.clone(), rows)?;
    let port = writer.persist(dest(), stream::iter(expected.clone().map(Ok))).await?;
    assert_eq!(port.rows, rows);
    assert!(!port.offsets.is_empty());
    assert_eq!(s.traffic().gets, 0);
    let mut receipt = UnitReceipt {
        node: op.id.clone(),
        unit: dest().unit,
        execution: "output".into(),
        dependencies: "input".into(),
        attempt: 2,
        coverage: Coverage {
            scopes: rows,
            completed: rows,
            root: "root".into(),
            order: "order".into(),
            ready: None,
            routes: None,
        },
        ports: Map::from([(String::new(), port.clone())]),
    };
    assert!(dest().matches(&receipt));
    assert!(receipt.matches(&op, 2), "valid persisted port rejected for {ty:?} with {rows} rows");
    assert!(!receipt.matches(&op, 1));
    receipt.ports.get_mut("").unwrap().blobs = Some(String::new());
    assert!(!receipt.matches(&op, 2));
    receipt.ports.clear();
    assert!(!receipt.matches(&op, 2));

    drop(s);
    {
        let db = rusqlite::Connection::open_with_flags(
            dir.path().join("catalog/catalog.sqlite"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        if keys.is_empty() {
            assert_eq!(port.blobs, None);
        } else {
            let proof = port.blobs.as_ref().expect("missing transitive blob root");
            assert!(ancestors(&db, &keys[0]).contains(proof));
            assert!(ancestors(&db, proof).contains(&port.artifact.0));
            assert!(ancestors(&db, &keys[1]).is_empty(), "linked an invisible value");
        }
    }
    let (local, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let db = Store::open(dir.path().join("catalog"), local)?;
    let mut read = db.scan(Scan { root: &port.artifact.0, projection: &[0], schema: &schema });
    let actual = read.try_next().await?;
    assert_eq!(actual.as_ref().map(|b| b.columns()), expected.as_ref().map(|b| b.columns()));
    assert!(read.try_next().await?.is_none());
    assert_eq!(db.traffic().gets, u64::from(rows > 0));
    Ok(())
}

#[tokio::test]
async fn collection_follows_only_exclusive_descriptors_and_rebinds_shared_blob_hints() -> Result<()> {
    let (dir, s) = store();
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let schema = vec![Field::new("value", TypeSpec::Blob)];
    op.outputs.insert(String::new(), schema.clone());
    let blobs = s.blobs(&[vec![1; 65537].into(), vec![2; 65537].into()]).await?;
    let records = |refs: &[Blob]| {
        let mut b = FixedSizeBinaryBuilder::new(52);
        for value in refs {
            let Blob::Descriptor(d) = value else { panic!("expected external blob") };
            b.append_value(d).unwrap();
        }
        RecordBatch::try_from_iter([("value", Arc::new(b.finish()) as ArrayRef)]).unwrap()
    };
    let retained = tl_graph::LineageId("source".into());
    let input = s.tables().ingest(&retained, &schema, &records(&blobs[1..])).await?;
    s.history().put_source(&s.head("main")?, &retained, &input)?;
    let output = s.tables().ingest(&op.id, &schema, &records(&blobs)).await?;
    let key = s.seal(&op, "old", Map::from([(String::new(), output)]), 2)?.execution;
    let head = s.head("main")?;
    let before = s.traffic().gets;
    let (revision, (_, bytes, held)) = s.collector().drop_candidate(&key, "", &head)?;
    assert!(!held && (65538..131074).contains(&bytes));
    s.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, revision)))?;
    assert_eq!(s.traffic().gets, before);
    assert!(s.read_blob(&blobs[0]).await.is_err());
    drop(s);
    let (local, deleter) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Store::open(dir.path().join("catalog"), local)?;
    let cleanup = tl_collect::Cleanup::new(deleter);
    assert!(store.drain(&cleanup).await? > bytes);
    assert_eq!(store.read_blob(&blobs[1]).await?.as_ref(), vec![2; 65537]);
    assert!(store.read_blob(&blobs[0]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn withdrawal_follows_a_blob_across_distinct_blocks_of_one_port() -> Result<()> {
    let (_dir, store) = store();
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let schema = vec![Field::new("value", TypeSpec::Blob)];
    op.outputs.insert(String::new(), schema.clone());
    let blobs = store.blobs(&[vec![1; 65537].into()]).await?;
    let Blob::Descriptor(bytes) = &blobs[0] else { panic!("expected external blob") };
    let mut data = FixedSizeBinaryBuilder::new(52);
    let count = tl_catalog::TableRoot::BLOCK_ROWS + 1;
    for _ in 0..count {
        data.append_value(bytes).unwrap();
    }
    let batch = RecordBatch::try_from_iter([("value", Arc::new(data.finish()) as ArrayRef)]).unwrap();
    let output = store.tables().ingest(&op.id, &schema, &batch).await?;
    assert_eq!(output.blocks, 2);
    let key = store.seal(&op, "old", Map::from([(String::new(), output)]), count as u64)?.execution;
    let head = store.head("main")?;
    let (revision, (_, size, held)) = store.collector().drop_candidate(&key, "", &head)?;
    assert!(!held && size > 65537);
    store.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, revision)))?;
    assert_eq!(store.head("main")?.eviction_epoch, head.eviction_epoch + 2);
    assert!(store.read_blob(&blobs[0]).await.is_err());
    Ok(())
}

#[tokio::test]
async fn withdrawal_resumes_descriptors_beyond_one_bounded_closure_page() -> Result<()> {
    let (dir, s) = store();
    let mut op = numbers::compute(ComputeShape::Map1To1);
    let schema = vec![Field::new("a", TypeSpec::Blob), Field::new("b", TypeSpec::Blob)];
    op.outputs.insert(String::new(), schema.clone());
    // A block holds at most 2,048 rows. Two blob columns let one block link
    // more distinct descriptors than one 2,048-ID closure page.
    let count = 2100u32;
    let values: Vec<_> = (0..count)
        .map(|i| {
            let mut value = vec![0u8; 65537];
            value[..4].copy_from_slice(&i.to_le_bytes());
            value.into()
        })
        .collect();
    let blobs = s.blobs(&values).await?;
    drop(values);
    let column = |half: &[Blob]| {
        let mut data = FixedSizeBinaryBuilder::new(52);
        for blob in half {
            let Blob::Descriptor(d) = blob else { panic!("expected external blob") };
            data.append_value(d).unwrap();
        }
        Arc::new(data.finish()) as ArrayRef
    };
    let (a, b) = blobs.split_at(blobs.len() / 2);
    let batch = RecordBatch::try_from_iter([("a", column(a)), ("b", column(b))]).unwrap();
    let output = s.tables().ingest(&op.id, &schema, &batch).await?;
    assert_eq!(output.blocks, 1);
    let rows = u64::from(count / 2);
    let key = s.seal(&op, "old", Map::from([(String::new(), output)]), rows)?.execution;
    let head = s.head("main")?;
    let (revision, (_, preview, held)) = s.collector().drop_candidate(&key, "", &head)?;
    assert!(!held && preview > u64::from(count) * 65537);
    s.collector().withdraw(&key, "", head.eviction_epoch, Some((&head, revision)))?;
    // The first page persists a descriptor cursor and the second finishes.
    assert_eq!(s.head("main")?.eviction_epoch, head.eviction_epoch + 2);
    for index in [0, 1049, 1050, 2099] {
        assert!(s.read_blob(&blobs[index]).await.is_err());
    }
    drop(s);
    let (local, deleter) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Store::open(dir.path().join("catalog"), local)?;
    // A column extent counted again on the continuation page would exceed
    // the retired physical bytes.
    let drained = store.drain(&tl_collect::Cleanup::new(deleter)).await?;
    assert!(drained >= preview && drained < preview + 65537);
    assert_eq!(store.retired_bytes()?, 0);
    Ok(())
}

#[tokio::test]
async fn empty_dense_blob_port_is_complete_without_a_block() -> Result<()> {
    check(TypeSpec::Blob, 0).await
}

#[tokio::test]
async fn nullable_blob_port_links_the_visible_descriptor() -> Result<()> {
    check(TypeSpec::Nullable(Box::new(TypeSpec::Blob)), 2).await
}

#[tokio::test]
async fn list_port_carries_only_visible_blob_links() -> Result<()> {
    let inner = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let lists = TypeSpec::List(Box::new(inner));
    check(TypeSpec::Nullable(Box::new(lists)), 3).await
}

#[tokio::test]
async fn direct_blob_and_ordinary_bytes_have_distinct_receipt_requirements() -> Result<()> {
    check(TypeSpec::Blob, 1).await?;
    check(TypeSpec::Bytes, 1).await
}
