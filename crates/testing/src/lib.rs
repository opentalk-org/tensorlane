//! Test harness shared by feature tests: temporary stores that live outside the repo.

use std::path::PathBuf;

/// A temporary directory holding a store and a disk cache; removed on drop.
pub struct TempStore {
    dir: tempfile::TempDir,
}

impl TempStore {
    pub fn new() -> TempStore {
        TempStore {
            dir: tempfile::tempdir().expect("temp dir"),
        }
    }
    pub fn store(&self) -> PathBuf {
        self.dir.path().join("store")
    }
    pub fn cache(&self) -> PathBuf {
        self.dir.path().join("cache")
    }
    pub fn catalog_url(&self) -> String {
        format!("sqlite://{}", self.dir.path().join("catalog.db").display())
    }
}

impl Default for TempStore {
    fn default() -> Self {
        TempStore::new()
    }
}
