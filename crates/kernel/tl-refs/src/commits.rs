//! Commit objects in the bucket. Every backend keeps them, so a store can be restored from the bucket alone.
use bytes::Bytes;
use tl_core::{Result, invalid, runtime};
use tl_objects::Objects;

pub(crate) fn key(hash: &str) -> Result<String> {
    if hash.is_empty() || !hash.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')) {
        return Err(invalid("commit hash must be lowercase hexadecimal"));
    }
    Ok(format!("commits/{hash}.cbor"))
}

/// Fail unless `stored`, which a write under `hash` ran into, is what it wanted to write.
pub(crate) fn same(hash: &str, stored: Option<&[u8]>, cbor: &[u8]) -> Result<()> {
    match stored {
        Some(stored) if stored == cbor => Ok(()),
        Some(_) => Err(runtime(format!("commit {hash} is already stored with different content"))),
        None => Err(runtime(format!("commit {hash} disappeared while it was written"))),
    }
}

pub(crate) async fn get(objects: &dyn Objects, hash: &str) -> Result<Option<Bytes>> {
    Ok(objects.get(&key(hash)?).await?.map(|(cbor, _)| cbor))
}

pub(crate) async fn put(objects: &dyn Objects, hash: &str, cbor: Bytes) -> Result<()> {
    if objects.put_if_absent(&key(hash)?, cbor.clone()).await?.is_some() {
        return Ok(());
    }
    same(hash, get(objects, hash).await?.as_deref(), &cbor)
}

#[test]
fn commits_are_named_by_lowercase_hash_only() {
    assert_eq!(key("0af").unwrap(), "commits/0af.cbor");
    assert!(["0aF", "../x", ""].iter().all(|hash| key(hash).is_err()));
}
