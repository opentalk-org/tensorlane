use tl_storage::{ObjectMeta, Read};

#[test]
fn range_receipts_require_the_same_version_and_length() {
    let mut meta =
        ObjectMeta { key: "key".into(), etag: "v1".into(), generation: None, size: 12, modified_s: 9 };
    let mut read = Read { key: "key", range: Some(4..12), if_match: Some("v1") };
    assert!(read.matches(&meta, 8));
    assert!(!read.matches(&meta, 7));
    read.range = Some(5..13);
    assert!(!read.matches(&meta, 8));
    read.range = None;
    assert!(!read.matches(&meta, 8));
    assert!(read.matches(&meta, 12));
    meta.etag = "v2".into();
    assert!(!read.matches(&meta, 12));
}
