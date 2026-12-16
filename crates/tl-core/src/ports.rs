use super::*;
use std::ops::Range;

/// One immutable repository view. Paths must be unique and repository-relative.
/// The listing is authoritative. Adapters only serve bytes from that view.
pub trait Vfs {
    fn paths(&self) -> Vec<String>;
    fn read(&self, path: &str) -> Result<Vec<u8>>;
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
pub trait SqlLogicalValidator {
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>;
}
pub trait CompilerHook {
    fn compile(&self, vfs: &dyn Vfs, sql: &dyn SqlLogicalValidator) -> Result<(DesiredGraph, SourceMap)>;
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub key: String,
    pub etag: String,
    pub size: u64,
    pub modified: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Condition {
    Any,
    Absent,
    Match(String),
}
pub trait ObjectStore: Send + Sync {
    fn head(&self, key: &str) -> Result<ObjectMeta>;
    fn get(&self, key: &str, range: Option<Range<u64>>, etag: Option<&str>) -> Result<Vec<u8>>;
    fn put(&self, key: &str, data: &[u8], condition: Condition) -> Result<ObjectMeta>;
    fn delete(&self, key: &str, condition: Condition) -> Result<()>;
    fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>>;
}
pub trait WorkerCall {
    fn actor_log(&self) -> Map<BucketKey, CheckpointRef> {
        Map::new()
    }
    fn cancelled(&self) -> bool {
        false
    }
    fn call(&mut self, op: &OpNode, batch: &[u8], emit: &mut dyn FnMut(&[u8]) -> Result<()>) -> Result<()>;
}
