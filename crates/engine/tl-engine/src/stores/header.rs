//! `store.toml`, which names a store and never changes.
use std::fs;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use serde::{Deserialize, Serialize};
use tl_core::{Result, invalid, runtime};
use tl_run::StoreId;

pub(super) const HEADER: &str = "store.toml";
const VERSION: u32 = 2;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Header {
    pub store_id: String,
    pub version: u32,
    pub block_rows: u32,
    /// Where the data is instead, if this directory only points there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<String>,
}

impl Header {
    pub fn fresh() -> Self {
        let store_id = uuid::Uuid::now_v7().to_string();
        Self { store_id, version: VERSION, block_rows: 65_536, bucket: None }
    }

    pub fn parse(text: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(text).map_err(|_| invalid("store.toml is not UTF-8"))?;
        let header: Self = toml::from_str(text).map_err(|error| invalid(format!("store.toml: {error}")))?;
        if header.version != VERSION {
            let found = header.version;
            return Err(invalid(format!("the store has version {found}, but this tl reads {VERSION}")));
        }
        // It becomes a directory name.
        if uuid::Uuid::parse_str(&header.store_id).is_err() {
            return Err(invalid("store.toml has no valid store_id"));
        }
        Ok(header)
    }

    /// The store whose data is at `place`, beside this header.
    pub fn here(self, place: &str) -> Result<StoreId> {
        match self.bucket {
            Some(bucket) => Err(invalid(format!("the data of {place} is in {bucket}, use that address"))),
            None => Ok(StoreId(self.store_id)),
        }
    }

    pub fn text(&self) -> Result<String> {
        toml::to_string(self).map_err(runtime)
    }

    pub fn read(path: &Path) -> Result<Option<Self>> {
        match fs::read(path) {
            Ok(text) => Self::parse(&text).map(Some),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(runtime(format!("{error}: {}", path.display()))),
        }
    }

    /// Write it unless another process was faster, and return the one that is there.
    pub fn create(self, path: &Path) -> Result<Self> {
        let dir = path.parent().ok_or_else(|| invalid("a store needs a directory"))?;
        // Data without a header is not a new store.
        if fs::read_dir(dir).map_err(runtime)?.flatten().any(|entry| entry.file_name() == "refs") {
            return Err(invalid(format!("the store has data but no {HEADER}: {}", dir.display())));
        }
        let mut staged = tempfile::Builder::new()
            .prefix(".store")
            .permissions(fs::Permissions::from_mode(0o644))
            .tempfile_in(dir)
            .map_err(runtime)?;
        staged.write_all(self.text()?.as_bytes()).map_err(runtime)?;
        staged.as_file().sync_all().map_err(runtime)?;
        match staged.persist_noclobber(path) {
            Ok(_) => Ok(self),
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => {
                Self::read(path)?.ok_or_else(|| runtime("store.toml disappeared"))
            }
            Err(error) => Err(runtime(error.error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_header_stays() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(HEADER);
        let first = Header::fresh().create(&path).unwrap();
        assert_eq!(Header::fresh().create(&path).unwrap(), first);
        assert_eq!(Header::read(&path).unwrap(), Some(first));
    }

    #[test]
    fn a_damaged_or_foreign_header_is_no_new_store() {
        assert!(Header::parse(b"store_id = \"../x\"\nversion = 2\nblock_rows = 65536\n").is_err());
        assert!(Header::parse(b"version = 2").is_err());
        let newer = Header { version: 3, ..Header::fresh() }.text().unwrap();
        assert!(Header::parse(newer.as_bytes()).is_err());
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("refs")).unwrap();
        assert!(Header::fresh().create(&dir.path().join(HEADER)).is_err());
    }
}
