//! Small documents and source packs of a store, for hosts that know nothing about its refs.
use std::ops::Range;

use bytes::Bytes;
use futures_util::stream::{self, BoxStream};
use futures_util::{StreamExt, TryStreamExt};
use tl_core::{Error, Result, invalid, raw_hash, runtime};
use tl_graph::ActorId;
use tl_objects::Payload;
use tl_refs::RefKeys;
use tl_run::{GitRun, RunId};
use tl_tables::{GitRef, decode_cbor, encode_cbor, git_pack_keys};
use tl_types::{ActorCheckpoint, CasToken, RunRecord};

use super::project::ProjectStore;
use crate::rows::hex;
use crate::seams::SourcePack;

/// Most of an object that comes without its size.
const UNSIZED: usize = 64 << 20;
/// Failed runs that a list may have.
const FAILURES: usize = 4096;

/// A control document, such as sealed secrets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Document {
    pub body: Option<Bytes>,
    /// Names what was read, for the write that replaces it.
    pub version: Option<String>,
}

/// An object while it is read.
pub struct ObjectStream {
    pub size: u64,
    pub data: BoxStream<'static, Result<Bytes>>,
}

impl ProjectStore {
    /// The object of a document in a store whose refs are objects.
    pub fn document_key(name: &str) -> String {
        RefKeys::control(name)
    }

    pub async fn document(&self, name: &str) -> Result<Document> {
        let state = self.refs().get(&RefKeys::control(name)).await?;
        let version = state.token.map(|token| serde_json::to_string(&token)).transpose().map_err(runtime)?;
        Ok(Document { body: state.body, version })
    }

    /// Replace a document, unless somebody changed it since `version`.
    pub async fn swap_document(&self, name: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
        let token = version.map(serde_json::from_str::<CasToken>).transpose().map_err(runtime)?;
        self.refs().cas(&RefKeys::control(name), token.as_ref(), Some(body)).await
    }

    /// The source of a run that goes on somewhere. Its owner recorded it before the first unit.
    pub async fn run_source(&self, run: &str) -> Result<Option<GitRun>> {
        let Some(body) = self.refs().get(&RefKeys::run(run)).await?.body else { return Ok(None) };
        Ok(Some(decode_cbor::<RunRecord>(&body)?.git))
    }

    /// Which actor a lifetime belongs to, and how many of its calls the state has.
    pub async fn actor_position(&self, lifetime: &str) -> Result<Option<(ActorId, u64)>> {
        let Some(body) = self.refs().get(&RefKeys::actor(lifetime)).await?.body else { return Ok(None) };
        let known: ActorCheckpoint = decode_cbor(&body)?;
        Ok(Some((known.actor, known.seq)))
    }

    /// Up to `limit` runs that a retry can continue, the newest first.
    pub async fn failed_runs(&self, limit: usize) -> Result<Vec<RunId>> {
        let failures = self.refs().list(RefKeys::failures(), None, FAILURES).await?;
        let mut failures: Vec<_> = failures.into_iter().map(|entry| (entry.modified_ms, entry.key)).collect();
        failures.sort_unstable_by(|a, b| b.cmp(a));
        let names = failures.iter().filter_map(|(_, key)| key.strip_prefix(RefKeys::failures()));
        Ok(names.take(limit).map(str::to_owned).collect())
    }

    /// Keep the commit `sha` for the peers of a cluster, unless it is there. The engine archives the source of a
    /// run when it ends, but other nodes need it before. No run has this name, so that collection drops it once
    /// nobody uses it.
    pub async fn put_source<F>(&self, sha: &str, pack: impl FnOnce() -> F) -> Result<()>
    where
        F: Future<Output = Result<SourcePack>>,
    {
        let key = RefKeys::git(sha);
        let known = self.refs().get(&key).await?;
        if let Some(body) = &known.body {
            let packs = decode_cbor::<GitRef>(body)?.pack_hashes;
            let mut complete = true;
            for name in packs.iter().flat_map(|hash| git_pack_keys(hash)) {
                complete &= self.objects().head(&name).await?.is_some();
            }
            if complete {
                return Ok(());
            }
        }
        let SourcePack { pack, index } = pack().await?;
        let hash = hex(&raw_hash(&pack));
        let [data, toc] = git_pack_keys(&hash);
        let objects = self.objects();
        tokio::try_join!(objects.put_if_absent(&data, pack), objects.put_if_absent(&toc, index))?;
        let body = encode_cbor(&GitRef { git_sha: sha.to_owned(), pack_hashes: vec![hash] })?;
        // Losing against another writer of the same commit is fine.
        self.refs().cas(&key, known.token.as_ref(), Some(body.into())).await.map(drop)
    }

    /// The pack of the commit `sha`, or `None` if nobody put it there.
    pub async fn source_pack(&self, sha: &str) -> Result<Option<Bytes>> {
        let Some(body) = self.refs().get(&RefKeys::git(sha)).await?.body else { return Ok(None) };
        let known: GitRef = decode_cbor(&body)?;
        let [hash] = known.pack_hashes.as_slice() else { return Ok(None) };
        let [data, _] = git_pack_keys(hash);
        let pack = self.objects().get(&data).await?;
        pack.map(|(pack, _)| Some(pack))
            .ok_or_else(|| Error::VersionGone(format!("the source {sha} was collected")))
    }

    /// One object, for a worker without a key of the bucket. Nothing comes for a range behind its end.
    pub async fn read_object(&self, key: &str, range: Option<Range<u64>>) -> Result<Option<ObjectStream>> {
        if range.as_ref().is_some_and(|range| range.start > range.end) {
            return Err(invalid("reversed byte range"));
        }
        let Some(meta) = self.objects().head(key).await? else { return Ok(None) };
        let range = range.map(|range| range.start.min(meta.len)..range.end.min(meta.len));
        if range.as_ref().is_some_and(Range::is_empty) {
            return Ok(Some(ObjectStream { size: meta.len, data: stream::empty().boxed() }));
        }
        let data = self.objects().get_stream(key, range, Some(&meta.token)).await?;
        Ok(Some(ObjectStream { size: meta.len, data }))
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
            None => Payload::Bytes(whole(body).await?),
        };
        self.objects().put(key, data).await.map(drop)
    }
}

async fn whole(mut body: BoxStream<'static, Result<Bytes>>) -> Result<Bytes> {
    let mut whole = Vec::new();
    while let Some(part) = body.try_next().await? {
        if whole.len() + part.len() > UNSIZED {
            return Err(invalid("an object of this size needs a Content-Length"));
        }
        whole.extend_from_slice(&part);
    }
    Ok(whole.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stores::{Place, StoreHost};

    #[tokio::test]
    async fn a_range_ends_with_its_object() {
        let dir = tempfile::tempdir().unwrap();
        let host = StoreHost { cache: dir.path().join("cache"), postgres: None };
        let store = ProjectStore::open(Place::Disk(dir.path().join("store")), &host).await.unwrap();
        for (key, text) in [("jobs/7/empty", ""), ("jobs/7/five", "hello")] {
            store.objects().put(key, Payload::Bytes(Bytes::from(text))).await.unwrap();
        }
        let read = async |key: &str, range| {
            let found = store.read_object(key, range).await.unwrap().unwrap();
            (found.size, whole(found.data).await.unwrap())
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
}
