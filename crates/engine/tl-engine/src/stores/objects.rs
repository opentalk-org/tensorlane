//! Single objects of a store, for a server that hands them to workers without a key of the bucket.
use std::ops::Range;

use bytes::Bytes;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use tl_core::{Result, invalid, runtime};
use tl_objects::{ObjectEntry, Payload};
use tl_refs::RefKeys;
use tl_types::CasToken;

use super::project::ProjectStore;

/// Most of an object that comes without its size.
const UNSIZED: usize = 64 << 20;
/// Most of an object that is written under a condition, which takes it as a whole.
const CONDITIONAL: usize = 256 << 20;
/// Largest new object that is kept in memory, where a retry needs no second upload.
const BUFFERED: u64 = 16 << 20;
/// Fewest keys that are listed at once.
const PAGE: usize = 1000;

/// An object while it is read.
pub struct ObjectStream {
    pub size: u64,
    /// Names what is read, for the write that replaces it.
    pub version: String,
    pub data: BoxStream<'static, Result<Bytes>>,
}

fn version(token: &CasToken) -> Result<String> {
    serde_json::to_string(token).map_err(runtime)
}

impl ProjectStore {
    /// One object, or a part of it. Nothing comes for a range behind its end.
    pub async fn read_object(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<ObjectStream>> {
        if range.as_ref().is_some_and(|range| range.start > range.end) {
            return Err(invalid("reversed byte range"));
        }
        if range.is_none() && key.starts_with(RefKeys::all()) {
            // A ref is small and may change between two requests, so one has to get all of it.
            let Some((body, token)) = self.objects().get(key).await? else { return Ok(None) };
            let (size, version) = (body.len() as u64, version(&token)?);
            return Ok(Some(ObjectStream { size, version, data: stream::iter([Ok(body)]).boxed() }));
        }
        let Some(meta) = self.objects().head(key).await? else { return Ok(None) };
        let (size, version) = (meta.len, version(&meta.token)?);
        let range = range.map(|range| range.start.min(size)..range.end.min(size));
        if range.as_ref().is_some_and(Range::is_empty) {
            return Ok(Some(ObjectStream { size, version, data: stream::empty().boxed() }));
        }
        let data = self.objects().get_stream(key, range, Some(&meta.token)).await?;
        Ok(Some(ObjectStream { size, version, data }))
    }

    pub async fn write_object(
        &self,
        key: &str,
        size: Option<u64>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<()> {
        let data = match size {
            Some(len) => Payload::Stream { len, stream: body },
            // Object stores want to know the size first.
            None => Payload::Bytes(whole(body, UNSIZED).await?),
        };
        self.objects().put(key, data).await.map(drop)
    }

    /// Write an object if it still has the version `expected`, or is not there without one. Returns its new version,
    /// or `None` if somebody else was faster.
    pub async fn swap_object(
        &self,
        key: &str,
        expected: Option<&str>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        let expected = expected.map(serde_json::from_str::<CasToken>).transpose();
        // No object ever had a version that nobody can read.
        let Ok(expected) = expected else { return Ok(None) };
        let body = whole(body, CONDITIONAL).await?;
        let token = match &expected {
            Some(expected) => self.objects().put_if_match(key, expected, body).await?,
            None => self.objects().put_if_absent(key, body).await?,
        };
        token.as_ref().map(version).transpose()
    }

    /// Write an object that never changes. Returns its version, or `None` if there is one already, which stays.
    pub async fn create_object(
        &self,
        key: &str,
        size: Option<u64>,
        body: BoxStream<'static, Result<Bytes>>,
    ) -> Result<Option<String>> {
        let Some(len) = size.filter(|size| *size > BUFFERED) else {
            return self.swap_object(key, None, body).await;
        };
        let token = self.objects().put_payload_if_absent(key, Payload::Stream { len, stream: body }).await?;
        token.as_ref().map(version).transpose()
    }

    pub async fn delete_object(&self, key: &str) -> Result<()> {
        self.objects().delete_batch(&[key.to_owned()]).await.map(drop)
    }

    /// Up to `limit` objects after `after` in the order of their keys, of those that `shown` admits. Fewer end the
    /// list.
    pub async fn list_objects(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
        shown: &(dyn Fn(&str) -> bool + Send + Sync),
    ) -> Result<Vec<ObjectEntry>> {
        let (mut found, mut after) = (Vec::new(), after.map(str::to_owned));
        let most = limit.max(PAGE);
        while found.len() < limit {
            let page = self.objects().list(prefix, after.as_deref(), most).await?;
            let more = page.len() == most;
            after = page.last().map(|entry| entry.key.clone());
            found.extend(page.into_iter().filter(|entry| shown(&entry.key)));
            if !more {
                break;
            }
        }
        found.truncate(limit);
        Ok(found)
    }
}

async fn whole(mut body: BoxStream<'static, Result<Bytes>>, most: usize) -> Result<Bytes> {
    let mut whole = Vec::new();
    while let Some(part) = body.try_next().await? {
        if whole.len() + part.len() > most {
            return Err(invalid(format!(
                "an object of more than {} MiB needs a Content-Length and no condition",
                most >> 20
            )));
        }
        whole.extend_from_slice(&part);
    }
    Ok(whole.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stores::{Place, StoreHost};

    async fn store(dir: &std::path::Path) -> ProjectStore {
        let host = StoreHost { cache: dir.join("cache"), postgres: None };
        ProjectStore::open(Place::Disk(dir.join("store")), &host).await.unwrap()
    }

    #[tokio::test]
    async fn a_range_ends_with_its_object() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        for (key, text) in [("jobs/7/empty", ""), ("jobs/7/five", "hello")] {
            store.objects().put(key, Payload::Bytes(Bytes::from(text))).await.unwrap();
        }
        let read = async |key: &str, range| {
            let found = store.read_object(key, range).await.unwrap().unwrap();
            (found.size, whole(found.data, UNSIZED).await.unwrap())
        };
        assert_eq!(read("jobs/7/empty", Some(0..1)).await, (0, Bytes::new()));
        assert_eq!(read("jobs/7/empty", None).await, (0, Bytes::new()));
        assert_eq!(read("jobs/7/five", Some(5..9)).await, (5, Bytes::new()));
        assert_eq!(read("jobs/7/five", Some(3..9)).await, (5, Bytes::from("lo")));
        assert!(store.read_object("jobs/7/none", Some(0..1)).await.unwrap().is_none());
        // Also behind the end, where both sides would come down to the same place.
        for (start, end) in [(3, 1), (9, 7)] {
            let refused = store.read_object("jobs/7/five", Some(Range { start, end })).await;
            assert!(refused.is_err_and(|error| error.to_string().contains("reversed")));
        }
    }

    #[tokio::test]
    async fn a_list_goes_on_behind_what_it_does_not_show() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let keys: Vec<_> = (0..PAGE + 2).map(|i| format!("hidden/{i:04}")).collect();
        for key in keys.iter().map(String::as_str).chain(["shown/a", "shown/b", "shown/c"]) {
            store.objects().put(key, Payload::Bytes(Bytes::new())).await.unwrap();
        }
        let list = async |after: Option<&str>, limit| {
            let found = store.list_objects("", after, limit, &|key| key.starts_with("shown/")).await.unwrap();
            found.into_iter().map(|entry| entry.key).collect::<Vec<_>>()
        };
        assert_eq!(list(None, 2).await, ["shown/a", "shown/b"]);
        assert_eq!(list(Some("shown/b"), 2).await, ["shown/c"]);
        assert!(list(None, 0).await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_large_object_is_created_once() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(dir.path()).await;
        let count = (BUFFERED >> 20) as usize + 1;
        let create = |byte: u8| {
            let store = store.clone();
            let parts = vec![Ok(Bytes::from(vec![byte; 1 << 20])); count];
            async move {
                let size = Some((count as u64) << 20);
                store.create_object("jobs/7/large", size, stream::iter(parts).boxed()).await.unwrap()
            }
        };
        let tasks: Vec<_> = (1..=6).map(|byte| (byte, tokio::spawn(create(byte)))).collect();
        let mut winners = Vec::new();
        for (byte, task) in tasks {
            winners.extend(task.await.unwrap().map(|version| (byte, version)));
        }
        let [(winner, version)] = &winners[..] else { panic!("{winners:?}") };
        assert_eq!(create(9).await, None);
        let found = store.read_object("jobs/7/large", None).await.unwrap().unwrap();
        assert_eq!((found.size, &found.version), ((count as u64) << 20, version));
        let content = whole(found.data, UNSIZED).await.unwrap();
        assert!(content.iter().all(|byte| byte == winner));
    }
}
