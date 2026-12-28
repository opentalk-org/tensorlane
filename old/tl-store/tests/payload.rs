mod common;
use bytes::Bytes;
use common::{batch, schema, store};
use futures::TryStreamExt;
use tl_graph::LineageId;
use tl_pack::{ArtifactReader, Blob};
use tl_work::Scan;

#[tokio::test]
async fn persisted_projection_and_repack() {
    let (_root, s) = store();
    let data = batch((0..600).collect(), (400..1000).collect());
    let root = s.tables().ingest(&LineageId("a".into()), &schema(), &data).await.unwrap();
    let scan = |projection: &[usize]| s.scan(Scan { root: &root.content, schema: &schema(), projection });
    assert_eq!(s.traffic().puts, 1);
    let one = scan(&[1]).try_next().await.unwrap().unwrap();
    assert_eq!(one.column(0), data.column(1));
    let partial = s.traffic();
    assert_eq!(partial.gets, 1);
    assert!(partial.bytes_read < partial.bytes_written);
    let both = scan(&[1, 0]).try_next().await.unwrap().unwrap();
    assert_eq!(both.column(1), data.column(0));
    assert_eq!(s.traffic().gets, 2);
    s.tables().compact(&root.content, 0).await.unwrap();
    let after = scan(&[1]).try_next().await.unwrap().unwrap();
    assert_eq!(one, after);
    assert_eq!(s.tables().ingest(&LineageId("a".into()), &schema(), &data).await.unwrap(), root);
    assert!(scan(&[2]).try_next().await.is_err());
}
#[tokio::test]
async fn empty_and_duplicate_primary_keys() {
    let (_root, s) = store();
    let id = LineageId("a".into());
    let empty = s.tables().ingest(&id, &schema(), &batch(vec![], vec![])).await.unwrap();
    assert!(
        s.scan(Scan { root: &empty.content, schema: &schema(), projection: &[0] })
            .try_next()
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(s.traffic().requests, 0);
    assert!(s.tables().ingest(&id, &schema(), &batch(vec![3, 3], vec![1, 2])).await.is_err());
}
#[tokio::test]
async fn blobs_pack_once_and_resolve_lazily() {
    let (_root, s) = store();
    let values = [
        Bytes::from(vec![1; 65536]),
        Bytes::from(vec![2; 65537]),
        Bytes::from(vec![3; 4 << 20]),
        Bytes::from(vec![4; (4 << 20) + 1]),
    ];
    let blobs = s.blobs(&values).await.unwrap();
    assert_eq!(s.traffic().puts, 2);
    assert!(matches!(blobs[0], Blob::Inline(_)));
    let Blob::Descriptor(d) = &blobs[2] else { panic!() };
    assert_ne!(&d[32..40], &[0; 8]);
    assert_eq!(&d[40..44], &65537u32.to_le_bytes());
    assert_eq!(s.blobs(&values).await.unwrap(), blobs);
    assert_eq!(s.traffic().requests, 2);
    assert_eq!(s.read_blob(&blobs[2]).await.unwrap(), values[2]);
    assert_eq!(s.traffic().bytes_read, 4 << 20);
}

#[tokio::test]
async fn chunked_roundtrip_is_lazy_and_key_checks_cross_pages() {
    let (_root, s) = store();
    let id = LineageId("ints".into());
    let data = batch((0..5000).collect(), (0..5000).map(|v| v * 2).collect());
    let r = s.tables().ingest(&id, &schema(), &data).await.unwrap();
    let mut scan = s.scan(Scan { root: &r.content, schema: &schema(), projection: &[0, 1] });
    assert_eq!(s.traffic().gets, 0);
    let mut pos = 0;
    while let Some(block) = scan.try_next().await.unwrap() {
        assert_eq!(block.column(0), &data.column(0).slice(pos, block.num_rows()));
        pos += block.num_rows();
    }
    assert_eq!(pos, 5000);
    assert!(r.blocks > 1);
    assert_eq!(s.traffic().gets, 1);
    assert_eq!(s.traffic().puts, 1);
    let duplicate = batch((0..4999).chain([0]).collect(), (0..5000).collect());
    assert!(s.tables().ingest(&id, &schema(), &duplicate).await.is_err());
}

#[tokio::test]
async fn multipart_blob_respects_local_transfer_limit() {
    use tl_storage::Local;
    use tl_store::Store;
    let temp = tempfile::tempdir().unwrap();
    let (local, _) = Local::open(temp.path().join("objects"), 2, 16 << 20).unwrap();
    let s = Store::create(temp.path().join("catalog"), local).unwrap();
    let input = Bytes::from(vec![27; (32 << 20) + 17]);
    let blobs = s.blobs(std::slice::from_ref(&input)).await.unwrap();
    assert_eq!(s.traffic().multipart, 5);
    let offset = (16 << 20) - 2;
    assert_eq!(s.blob_range(&blobs[0], offset..offset + 4).await.unwrap(), &[27; 4][..]);
    assert_eq!(s.traffic().bytes_read, 4);
    assert_eq!(s.read_blob(&blobs[0]).await.unwrap(), input);
}
