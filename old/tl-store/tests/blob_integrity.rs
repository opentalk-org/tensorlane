use bytes::Bytes;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{fs, path::Path};
use tl_core::{Error, Result};
use tl_pack::Blob;
use tl_storage::Local;
use tl_store::Store;

const SIZE: u64 = 65_537;

fn open(root: &Path) -> Result<Store<Local>> {
    let (objects, _) = Local::open(root.join("objects"), 2, 1 << 20)?;
    let catalog = root.join("catalog");
    if catalog.exists() { Store::open(catalog, objects) } else { Store::create(catalog, objects) }
}

async fn packed(root: &Path) -> Result<Vec<Blob>> {
    let values = [Bytes::from(vec![17; SIZE as usize]), Bytes::from(vec![87; SIZE as usize])];
    let store = open(root)?;
    let blobs = store.blobs(&values).await?;
    assert_eq!(store.traffic().puts, 1);
    Ok(blobs)
}

fn change(root: &Path, edit: impl FnOnce(&mut Value)) {
    // Only the closed fixture's first location changes. Its sibling has the same length.
    let id = blake3::hash(&vec![17; SIZE as usize]).to_hex().to_string();
    let db = Connection::open(root.join("catalog/catalog.sqlite")).unwrap();
    let bytes: Vec<u8> =
        db.query_row("SELECT body FROM locations WHERE id=?1", [&id], |row| row.get(0)).unwrap();
    let mut loc: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(loc["offset"], 0);
    edit(&mut loc);
    let body = serde_json::to_vec(&loc).unwrap();
    assert_eq!(db.execute("UPDATE locations SET body=?1 WHERE id=?2", (body, id)).unwrap(), 1);
}

#[tokio::test]
async fn full_range_detects_changed_bytes_even_with_an_unchanged_etag() -> Result<()> {
    for pos in [0, SIZE / 2, SIZE - 1] {
        let dir = tempfile::tempdir().unwrap();
        let blobs = packed(dir.path()).await?;
        let path = fs::read_dir(dir.path().join("objects"))
            .unwrap()
            .map(|p| p.unwrap().path())
            .find(|p| p.is_file())
            .unwrap();
        let mut bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), 2 * SIZE as usize);
        bytes[pos as usize] ^= 16;
        fs::write(path, bytes).unwrap();

        let store = open(dir.path())?;
        assert!(
            matches!(store.blob_range(&blobs[0], 0..SIZE).await, Err(Error::Definition(msg)) if msg.contains("checksum"))
        );
        assert_eq!(store.traffic().gets, 1);
        assert_eq!(store.traffic().bytes_read, SIZE);
        assert!(store.read_blob(&blobs[0]).await.is_err());
        assert_eq!(store.traffic().requests, 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_shifted_location_cannot_serve_sibling_bytes() -> Result<()> {
    for field in ["offset", "len", "generation", "key", "etag", "checksum"] {
        let dir = tempfile::tempdir().unwrap();
        let blobs = packed(dir.path()).await?;
        change(dir.path(), |loc| {
            loc[field] = match field {
                "offset" => json!(SIZE),
                "len" => json!(SIZE + 1),
                "generation" => json!(2),
                _ => json!("changed"),
            };
        });
        let store = open(dir.path())?;
        assert!(matches!(store.blob_range(&blobs[0], 1..2).await, Err(Error::PlanStale)), "{field}");
        assert!(matches!(store.read_blob(&blobs[0]).await, Err(Error::PlanStale)), "{field}");
        assert_eq!(store.traffic().requests, 0);
        assert_eq!(store.blob_range(&blobs[1], 0..1).await?.as_ref(), &[87]);
        assert_eq!(store.traffic().bytes_read, 1);
    }
    Ok(())
}

#[tokio::test]
async fn old_locations_require_explicit_recovery() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let blobs = packed(dir.path()).await?;
    change(dir.path(), |loc| {
        loc.as_object_mut().unwrap().remove("blob_binding");
    });
    let store = open(dir.path())?;
    for read in [store.read_blob(&blobs[0]).await, store.blob_range(&blobs[0], 0..1).await] {
        assert!(matches!(read, Err(Error::VersionGone(msg)) if msg.contains("restore")));
    }
    assert_eq!(store.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn invalid_end_cannot_wrap_to_a_different_range() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let blobs = packed(dir.path()).await?;
    change(dir.path(), |loc| loc["offset"] = json!(u64::MAX - 1));
    let store = open(dir.path())?;
    assert!(matches!(store.blob_range(&blobs[0], 2..3).await, Err(Error::PlanStale)));
    assert_eq!(store.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn last_extent_near_the_end_of_the_address_space_does_not_wrap() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let blobs = packed(dir.path()).await?;
    change(dir.path(), |loc| loc["offset"] = json!(u64::MAX - SIZE));
    let store = open(dir.path())?;
    assert!(matches!(store.read_blob(&blobs[0]).await, Err(Error::PlanStale)));
    assert_eq!(store.traffic().requests, 0);
    Ok(())
}

#[tokio::test]
async fn descriptor_hints_are_advisory_for_ranges_and_full_reads() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let blobs = packed(dir.path()).await?;
    let Blob::Descriptor(mut data) = blobs[0] else { panic!() };
    data[32..44].fill(255);
    let alias = Blob::Descriptor(data);
    let store = open(dir.path())?;
    assert_eq!(store.blob_range(&alias, 1..2).await?.as_ref(), &[17]);
    assert_eq!(store.blob_range(&alias, 0..SIZE).await?, store.read_blob(&blobs[0]).await?);
    let traffic = store.traffic();
    assert_eq!((traffic.gets, traffic.requests, traffic.bytes_read), (3, 3, 1 + 2 * SIZE));
    Ok(())
}
