use super::*;
use fg_model::formats::{Span, blob_at};
use fg_model::ids::FileId;

#[tokio::test]
async fn bundle_is_fetched_once_checked_and_held_against_gc() {
    let (s, dir) = (fg_testkit::TempStore::default(), tempfile::tempdir().unwrap());
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let bytes = b"a canonical zstd tar".to_vec();
    let hash = fg_store::blobs::hash(&bytes);
    let mut pack = fg_store::blobs::PackWriter::new(FileId(3));
    pack.push(fg_store::blobs::key(&hash).unwrap(), bytes.clone().into());
    pack.finish(&store).await.unwrap();
    let at = blob_at(Span { pack: FileId(3), off: 0, len: bytes.len() as u64 });
    let envs = Arc::new(Envs::new(dir.path()));
    let path = envs.bundle(&store, &hash, at).await.unwrap();
    assert_eq!(
        (path.clone(), std::fs::read(&path).unwrap()),
        (dir.path().join(format!("bundles/{hash}.tar.zst")), bytes)
    );
    std::fs::remove_dir_all(s.dir.path()).unwrap(); // a second ask reads nothing
    assert_eq!(envs.bundle(&store, &hash, at).await.unwrap(), path);
    let wrong = "0".repeat(64);
    assert!(envs.bundle(&store, &wrong, at).await.is_err(), "the bytes must match the hash");
    assert!(envs.bundle(&store, "../x", at).await.is_err());
    let unpacked = dir.path().join(format!("bundles/{hash}"));
    std::fs::create_dir_all(&unpacked).unwrap(); // the worker's unpacked copy
    std::fs::create_dir_all(dir.path().join("bundles/.x.1")).unwrap(); // a staging dir of a live pid (1)
    let held = envs.hold(path.clone());
    assert!(envs.gc().is_empty() && unpacked.exists(), "a held bundle keeps its tar and its unpacked dir");
    drop(held);
    assert_eq!(envs.gc().len(), 2, "then both go; the live staging dir stays");
    assert!(!path.exists() && !unpacked.exists() && dir.path().join("bundles/.x.1").exists());
}
