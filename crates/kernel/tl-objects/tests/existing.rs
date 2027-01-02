//! A store directory that has to be there.
use std::fs;

use tl_objects::{LocalObjects, LocalObjectsConfig};

#[test]
fn an_existing_store_is_never_made() {
    let dir = tempfile::tempdir().unwrap();
    let at = |path: &str| dir.path().join(path);
    let config = || LocalObjectsConfig { root: at("store"), lock_dir: at("locks") };
    assert!(LocalObjects::existing(config()).is_err());
    assert!(!at("store").exists() && !at("locks").exists());
    fs::create_dir(at("store")).unwrap();
    LocalObjects::existing(config()).unwrap();
}
