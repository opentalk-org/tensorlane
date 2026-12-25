//! Grants bind a serialized extent to its private receiver.
#[tokio::test]
async fn disk_extent_requires_a_private_binding_and_the_exact_generation() {
    use tl_pack::ReadGrant;
    use tl_storage::{Condition, Local, ObjectWriter};
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let (storage, _) = Local::open(root.join("objects"), 2, 1024).unwrap();
    let key = "source/columns/shared";
    let data = b"outside payload outside";
    let version = storage.put(key, data, Condition::Absent).await.unwrap();
    let mut grant: ReadGrant = serde_json::from_value(serde_json::json!({
        "url":format!("local:{key}"),
        "directory":root.join("objects"),
        "range":{"start":8,"end":15},
        "etag":version.etag,
        "checksum":blake3::hash(b"payload").to_hex().to_string()
    }))
    .unwrap();
    assert!(grant.download().await.is_err());
    assert!(grant.bind_override(root, &tl_run::StoreId("other".into())).is_err());
    grant.bind_override(root, &tl_run::StoreId("source".into())).unwrap();
    assert_eq!(grant.download().await.unwrap().as_ref(), b"payload");
    let transferred: ReadGrant = serde_json::from_slice(&serde_json::to_vec(&grant).unwrap()).unwrap();
    assert!(transferred.download().await.is_err());
    storage.put(key, data, Condition::Match(version.etag)).await.unwrap();
    assert!(grant.download().await.is_err());
}
