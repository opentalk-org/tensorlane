//! What a store keeps beside its tables, in memory.
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Mutex;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::Result;
use tl_run::GcPolicy;
use tl_server::{ObjectBody, ObjectProxy, Retention};

/// Objects by their key, and which of them somebody asked for.
#[derive(Default)]
pub struct Shelf {
    pub objects: Mutex<BTreeMap<String, Bytes>>,
    pub asked: Mutex<Vec<String>>,
}

#[async_trait]
impl ObjectProxy for Shelf {
    async fn get(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<ObjectBody>> {
        self.asked.lock().unwrap().push(key.into());
        let Some(body) = self.objects.lock().unwrap().get(key).cloned() else { return Ok(None) };
        let size = body.len() as u64;
        let range = range.map_or(0..size, |range| range.start.min(size)..range.end.min(size));
        let parts = [Ok(body.slice(range.start as usize..range.end as usize))];
        Ok(Some(ObjectBody { size, version: None, data: stream::iter(parts).boxed() }))
    }

    async fn put(
        &self,
        key: &str,
        _: Option<u64>,
        body: stream::BoxStream<'static, Result<Bytes>>,
    ) -> Result<()> {
        self.asked.lock().unwrap().push(key.into());
        let parts: Vec<Bytes> = body.try_collect().await?;
        self.objects.lock().unwrap().insert(key.into(), parts.concat().into());
        Ok(())
    }
}

/// What collection keeps.
#[derive(Default)]
pub struct Rules(Mutex<GcPolicy>);

#[async_trait]
impl Retention for Rules {
    async fn policy(&self) -> Result<GcPolicy> {
        Ok(self.0.lock().unwrap().clone())
    }

    async fn change(&self, policy: &GcPolicy) -> Result<()> {
        *self.0.lock().unwrap() = policy.clone();
        Ok(())
    }
}
