use super::*;
use object_store::memory::InMemory;
use object_store::{ObjectStoreExt, PutPayload};

fn layer(dir: &std::path::Path, budget: u64) -> (Arc<InMemory>, Local) {
    let remote = Arc::new(InMemory::new());
    let local = Local::new(remote.clone());
    local.set_cache(DiskCache::open(dir, budget).unwrap());
    (remote, local)
}

/// Deletes `path` from the remote store only: a read that still succeeds came from disk.
async fn forget(remote: &InMemory, path: &Path) {
    remote.delete(path).await.unwrap();
}

#[tokio::test]
async fn kept_uploads_are_read_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (remote, local) = layer(dir.path(), 1 << 20);
    local.keep("groups/", true);
    let (put, parts, other) =
        (Path::from("groups/ab/g1.lance"), Path::from("groups/cd/g2.lance"), Path::from("edges/e1/g1.lance"));
    local.put(&put, PutPayload::from(&b"0123456789"[..])).await.unwrap();
    let mut upload = local.put_multipart(&parts).await.unwrap();
    upload.put_part(PutPayload::from(&b"abc"[..])).await.unwrap();
    upload.put_part(PutPayload::from(&b"defg"[..])).await.unwrap();
    upload.complete().await.unwrap();
    local.put(&other, PutPayload::from(&b"xyz"[..])).await.unwrap();
    for p in [&put, &parts, &other] {
        forget(&remote, p).await;
    }
    assert_eq!(local.get_range(&put, 2..5).await.unwrap().as_ref(), b"234");
    assert_eq!(local.get(&parts).await.unwrap().bytes().await.unwrap().as_ref(), b"abcdefg");
    assert_eq!(local.head(&parts).await.unwrap().size, 7);
    let got = local.get_ranges(&parts, &[0..1, 5..7]).await.unwrap();
    assert_eq!(got.iter().map(|b| b.as_ref()).collect::<Vec<_>>(), [&b"a"[..], b"fg"]);
    assert!(local.get_range(&other, 0..1).await.is_err(), "an unkept prefix's upload is not held");
    local.delete(&put).await.unwrap();
    assert!(local.get_range(&put, 0..1).await.is_err(), "a delete drops the disk copy");
}

#[tokio::test]
async fn unkept_tables_and_aborted_uploads_leave_nothing_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (remote, local) = layer(dir.path(), 1 << 20);
    local.keep("epacks", true);
    local.keep("epacks/", false);
    let path = Path::from("epacks/000000000001.epack");
    local.put(&path, PutPayload::from(&b"0123"[..])).await.unwrap();
    local.keep("blobs", true);
    let aborted = Path::from("blobs/01/0000000000000001.pack");
    let mut upload = local.put_multipart(&aborted).await.unwrap();
    upload.put_part(PutPayload::from(&b"abc"[..])).await.unwrap();
    upload.abort().await.unwrap();
    forget(&remote, &path).await;
    assert!(local.get_range(&path, 0..1).await.is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn held_files_count_against_the_budget_and_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let (remote, local) = layer(dir.path(), 10);
    local.keep("edges/e1", true);
    let (a, b, big) =
        (Path::from("edges/e1/a.lance"), Path::from("edges/e1/b.lance"), Path::from("edges/e1/big.lance"));
    local.put(&a, PutPayload::from(&b"aaaaaa"[..])).await.unwrap();
    local.put(&b, PutPayload::from(&b"bbbbbb"[..])).await.unwrap(); // evicts a
    local.put(&big, PutPayload::from(&[0u8; 11][..])).await.unwrap(); // above the budget: not held
    for p in [&a, &b, &big] {
        forget(&remote, p).await;
    }
    assert!(local.get_range(&a, 0..1).await.is_err() && local.get_range(&big, 0..1).await.is_err());
    std::fs::write(dir.path().join("x.part"), b"half").unwrap(); // a crash mid-upload
    let again = Local::new(remote);
    again.set_cache(DiskCache::open(dir.path(), 10).unwrap());
    assert_eq!(again.get_range(&b, 0..6).await.unwrap().as_ref(), b"bbbbbb");
    assert!(!dir.path().join("x.part").exists());
}
