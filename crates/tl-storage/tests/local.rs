use tl_storage::{
    Condition::*, Local, Multipart, ObjectDeleter, ObjectReader, ObjectStore, ObjectWriter, Read,
};

#[tokio::test]
async fn generations_fence_ranges_and_delete_even_for_identical_data() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut owner) = Local::open(dir.path(), 1, 64).unwrap();
    let (b, _) = Local::open(dir.path(), 1, 64).unwrap();
    let key = "tables/a";
    let old = a.put(key, b"abcdef", Absent).await.unwrap();
    let swap = Match(old.etag.clone());
    let (left, right) = tokio::join!(a.put(key, b"abcdef", swap.clone()), b.put(key, b"abcdef", swap));
    assert_ne!(left.is_ok(), right.is_ok());
    let now = left.or(right).unwrap();
    assert_ne!(now.etag, old.etag);
    assert!(a.get(Read { key, range: None, if_match: Some(&old.etag) }).await.is_err());
    assert_eq!(a.get(Read { key, range: Some(1..4), if_match: Some(&now.etag) }).await.unwrap(), b"bcd");
    assert!(a.get(Read { key, range: Some(5..8), if_match: None }).await.is_err());
    assert!(owner.delete(&[old]).await.is_err());
    assert_eq!(a.head(key).await.unwrap(), now);
    assert_eq!(owner.delete(&[now.clone(), now.clone()]).await.unwrap(), 6);
    assert_eq!(owner.delete(&[now]).await.unwrap(), 0);
    assert!(a.head(key).await.is_err());
    assert_eq!(a.traffic().bytes_read, 3);
}

#[tokio::test]
async fn parts_are_private_and_checked_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (s, _) = Local::open(dir.path(), 2, 4).unwrap();
    let k = "data/z";
    assert!(s.put("../escape", b"data", Any).await.is_err());
    assert!(s.put(k, b"oversize", Absent).await.is_err());
    let u = s.begin(k, Absent).await.unwrap();
    let part = u.upload(1, b"old").await.unwrap();
    u.upload(1, b"new").await.unwrap();
    assert!(u.complete(vec![part]).await.is_err());
    let u = s.begin(k, Absent).await.unwrap();
    u.upload(1, b"abc").await.unwrap();
    u.abort().await.unwrap();
    let u = s.begin(k, Absent).await.unwrap();
    let p = u.upload(2, b"def").await.unwrap();
    let q = u.upload(1, b"abc").await.unwrap();
    assert!(s.list("data/", None, 1).await.unwrap().is_empty());
    let m = u.complete(vec![q, p]).await.unwrap();
    assert!(s.get(Read { key: k, range: None, if_match: None }).await.is_err());
    assert_eq!(s.get(Read { key: k, range: Some(1..5), if_match: Some(&m.etag) }).await.unwrap(), b"bcde");
    let u = s.begin(k, Absent).await.unwrap();
    let p = u.upload(1, b"new").await.unwrap();
    assert!(u.complete(vec![p]).await.is_err());
    s.put("data/a", b"", Any).await.unwrap();
    assert_eq!(s.list("data/", None, 1).await.unwrap()[0].key, "data/a");
    assert_eq!(s.list("data/", Some("data/a"), 1).await.unwrap(), vec![m]);
}

/// Regression: a store copied without extended attributes (`cp -r`) lost
/// every object's key and generation, and reads failed with a bare "missing
/// object generation or key". The read must still refuse (the generation
/// fence is gone) and say what happened and how to copy correctly.
#[tokio::test]
async fn objects_copied_without_attributes_are_refused_with_the_cause() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = Local::open(dir.path(), 1, 64).unwrap();
    store.put("tables/a", b"abcdef", Absent).await.unwrap();
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() && xattr::get(&path, "user.tl_key").unwrap().is_some() {
            xattr::remove(&path, "user.tl_key").unwrap();
            xattr::remove(&path, "user.tl_version").unwrap();
        }
    }
    let error =
        store.get(Read { key: "tables/a", range: None, if_match: None }).await.unwrap_err().to_string();
    assert!(error.contains("store inconsistent"), "{error}");
    assert!(error.contains("cp -a"), "{error}");
    assert!(error.contains("tables/a"), "{error}");
}
