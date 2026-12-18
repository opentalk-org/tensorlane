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
    owner.delete(&[now.clone(), now.clone()]).await.unwrap();
    owner.delete(&[now]).await.unwrap();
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
