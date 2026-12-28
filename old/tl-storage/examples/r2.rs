//! Run explicitly against an isolated test bucket with the TL_R2_* environment configured.
//! The external harness owns provider request tracing and test bucket cleanup.
use tl_core::Result;
use tl_storage::{Condition, Multipart, ObjectMeta, ObjectReader, ObjectStore, ObjectWriter, R2, Read};

fn version(actual: &ObjectMeta, expected: &ObjectMeta) {
    assert_eq!(actual.key, expected.key);
    assert_eq!(actual.size, expected.size);
    assert_eq!(actual.etag, expected.etag);
    assert!(!actual.etag.is_empty());
}

async fn read(store: &impl ObjectReader, object: &ObjectMeta) -> Result<Vec<u8>> {
    store.get(Read { key: &object.key, range: None, if_match: Some(&object.etag) }).await
}

async fn conditional(store: &R2, key: &str) -> Result<ObjectMeta> {
    let old = store.put(key, b"initial", Condition::Absent).await?;
    assert_eq!(old.key, key);
    assert_eq!(old.size, 7);
    version(&store.head(key).await?, &old);
    assert_eq!(read(store, &old).await?, b"initial");
    assert!(store.put(key, b"must not replace", Condition::Absent).await.is_err());
    let replace = Condition::Match(old.etag.clone());
    let (a, b) =
        tokio::join!(store.put(key, b"first", replace.clone()), store.put(key, b"other", replace.clone()));
    let (now, bytes) = match (a, b) {
        (Ok(now), Err(_)) => (now, b"first"),
        (Err(_), Ok(now)) => (now, b"other"),
        _ => panic!("exactly one conditional writer must win"),
    };
    assert_ne!(old.etag, now.etag);
    assert!(store.put(key, b"stale", replace).await.is_err());
    assert!(read(store, &old).await.is_err());
    let stale = Read { key, range: Some(1..4), if_match: Some(&old.etag) };
    assert!(store.get(stale).await.is_err());
    let valid = Read { key, range: Some(1..4), if_match: Some(&now.etag) };
    assert_eq!(store.get(valid).await?, &bytes[1..4]);
    let truncated = Read { key, range: Some(3..8), if_match: Some(&now.etag) };
    assert!(store.get(truncated).await.is_err());
    assert_eq!(read(store, &now).await?, bytes);
    Ok(now)
}

async fn multipart(store: &impl ObjectStore, key: &str) -> Result<ObjectMeta> {
    let upload = store.begin(key, Condition::Absent).await?;
    let first = vec![0x1d; 5 << 20];
    let last = b"\0final";
    let tail = upload.upload(2, last).await?;
    let head = upload.upload(1, &first).await?;
    assert_eq!((head.number, tail.number), (1, 2));
    assert_ne!(head.etag, tail.etag);
    assert!(store.head(key).await.is_err(), "parts published before completion");
    let object = upload.complete(vec![head, tail]).await?;
    assert_eq!(object.key, key);
    assert_eq!(object.size, (first.len() + last.len()) as u64);
    version(&store.head(key).await?, &object);
    let at = first.len() as u64;
    let request = Read { key, range: Some(at - 2..at + 3), if_match: Some(&object.etag) };
    assert_eq!(store.get(request).await?, [0x1d, 0x1d, 0, b'f', b'i']);
    let bytes = read(store, &object).await?;
    assert!(bytes.starts_with(&first) && bytes[first.len()..] == last[..]);
    Ok(object)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let store = R2::open(4, 64 << 20)?;
    let prefix = format!("probe/{}/", uuid::Uuid::new_v4().simple());
    let a = conditional(&store, &format!("{prefix}a")).await?;
    let b = multipart(&store, &format!("{prefix}b")).await?;
    let key = format!("{prefix}c");
    let upload = store.begin(&key, Condition::Absent).await?;
    upload.upload(1, b"unpublished").await?;
    upload.abort().await?;
    assert!(store.head(&key).await.is_err());
    let page = store.list(&prefix, None, 1).await?;
    assert_eq!(page.len(), 1);
    version(&page[0], &a);
    let next = store.list(&prefix, Some(&a.key), 2).await?;
    assert_eq!(next.len(), 1);
    version(&next[0], &b);
    assert!(store.list(&prefix, Some(&b.key), 1).await?.is_empty());
    println!("Passed conditional writes, racing updates, guarded reads, multipart, abort and pagination");
    Ok(())
}
