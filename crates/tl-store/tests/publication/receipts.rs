use super::{git, store};
use arrow_array::{
    ArrayRef, BinaryArray, RecordBatch,
    builder::{FixedSizeBinaryBuilder, ListBuilder},
};
use futures::{TryStreamExt, stream};
use std::sync::Arc;
use tl_core::{Map, Result, Set};
use tl_graph::{ComputeShape, Field, TargetPort, TypeSpec};
use tl_storage::Local;
use tl_store::{ArtifactReader, ArtifactWriter, Blob, Store};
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
    let writer = s.dense_writer("save", &dest(), schema.clone(), rows)?;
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
