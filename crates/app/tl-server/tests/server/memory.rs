//! What the store of a server keeps beside its projects.
use std::collections::BTreeMap;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use tl_core::Result;
use tl_server::{ControlStore, Stored};

/// Control documents in memory. It sees what a real store would.
#[derive(Default)]
pub struct Memory(pub Mutex<BTreeMap<String, (u64, Bytes)>>);

#[async_trait]
impl ControlStore for Memory {
    async fn read(&self, name: &str, known: Option<&str>) -> Result<Option<Stored>> {
        let found = self.0.lock().unwrap().get(name).cloned();
        let found = found.map_or_else(Stored::default, |(version, body)| Stored {
            body: Some(body),
            version: Some(version.to_string()),
        });
        Ok((known.is_none() || found.version.as_deref() != known).then_some(found))
    }

    async fn swap(&self, name: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
        let mut all = self.0.lock().unwrap();
        let known = all.get(name).map(|(version, _)| *version);
        if known.map(|version| version.to_string()).as_deref() != version {
            return Ok(false);
        }
        all.insert(name.into(), (known.unwrap_or_default() + 1, body));
        Ok(true)
    }
}
