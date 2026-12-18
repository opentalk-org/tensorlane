//! Read-only snapshot access for compilers and repository adapters.
//! Vfs lists paths and reads bytes inside one supplied repository snapshot.
#![forbid(unsafe_code)]
use tl_core::{Error, Map, Result, invalid, repo_path};

/// One immutable repository view. Paths must be unique and repository-relative.
/// The listing is authoritative. Adapters only serve bytes from that view.
pub trait Vfs {
    fn paths(&self) -> Vec<String>;
    fn read(&self, path: &str) -> Result<Vec<u8>>;
    /// An editor can withdraw a snapshot while it is being checked. Ordinary
    /// immutable snapshots remain valid for the duration of a compilation.
    fn ensure_current(&self) -> Result<()> {
        Ok(())
    }
    fn text(&self, path: &str) -> Result<String> {
        String::from_utf8(self.read(repo_path(path)?)?)
            .map_err(|_| invalid(format!("invalid UTF-8 in {path}")))
    }
}
#[derive(Default, Clone)]
pub struct InMemoryVfs(pub Map<String, Vec<u8>>);
impl InMemoryVfs {
    pub fn add(&mut self, path: &str, data: impl Into<Vec<u8>>) {
        self.0.insert(path.into(), data.into());
    }
}
impl Vfs for InMemoryVfs {
    fn paths(&self) -> Vec<String> {
        self.0.keys().cloned().collect()
    }
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        self.0.get(repo_path(path)?).cloned().ok_or_else(|| Error::NotFound(format!("missing {path}")))
    }
}
