//! What keeps collection from deleting a commit that somebody starts to point at in the same moment.
//!
//! Refs and objects cannot change in one step, so both sides show what they do before they look at the other one.
//! Collection writes its lease, then lists the refs, and only then deletes commits. Whoever points a ref at a commit
//! that nothing else may need writes that ref first and then looks for a lease. So either collection sees the ref, or
//! its writer sees the lease, waits until it ends, and finds out whether the commit is still there.
//!
//! Commits are all that needs this. Once their turn is over, the data of every commit that is left is marked.
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Result, runtime};
use tl_refs::RefKeys;
use tl_run::CommitId;
use tl_types::{CasToken, decode_cbor, encode_cbor};

use crate::store::TableStore;

/// How long a collection that died keeps others waiting.
const LEASE_MS: u64 = 60_000;
/// Time that has to be left for a request that deletes.
const MARGIN_MS: u64 = LEASE_MS / 2;
const POLL: Duration = Duration::from_millis(250);

fn key() -> String {
    RefKeys::control("gc")
}

/// Body of `refs/control/gc` while commits are deleted, by the clock of the store.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaseRef {
    until_ms: u64,
}

/// The right to delete commits.
pub(super) struct Lease {
    until_ms: u64,
    token: CasToken,
}

impl Lease {
    /// Take the lease, or make sure that enough of it is left.
    pub async fn hold(held: Option<Self>, store: &TableStore, now_ms: u64) -> Result<Self> {
        let expected = match held {
            Some(lease) if lease.lasts(now_ms) => return Ok(lease),
            Some(lease) => Some(lease.token),
            None => {
                let state = store.refs.get(&key()).await?;
                let other = state.body.map(|body| decode_cbor::<LeaseRef>(&body)).transpose()?;
                if other.is_some_and(|other| now_ms < other.until_ms) {
                    return Err(runtime("another collection deletes commits right now, try again later"));
                }
                state.token
            }
        };
        let until_ms = now_ms + LEASE_MS;
        let body = Bytes::from(encode_cbor(&LeaseRef { until_ms })?);
        let token = store.refs.swap(&key(), expected.as_ref(), Some(body)).await?;
        let token = token.ok_or_else(|| runtime("another collection took over, try again later"))?;
        Ok(Self { until_ms, token })
    }

    /// Whether there is still time for a request that deletes.
    pub fn lasts(&self, now_ms: u64) -> bool {
        now_ms + MARGIN_MS < self.until_ms
    }

    /// Fail if somebody took the lease over.
    pub async fn check(&self, store: &TableStore) -> Result<()> {
        match store.refs.get(&key()).await?.token.as_ref() == Some(&self.token) {
            true => Ok(()),
            false => Err(runtime("another collection took over, try again later")),
        }
    }

    /// Let everybody go on who waits. A lease that somebody took over is not ours to end.
    pub async fn end(self, store: &TableStore) -> Result<()> {
        store.refs.cas(&key(), Some(&self.token), None).await.map(drop)
    }
}

impl TableStore {
    /// Point a ref at something that needs `commit`, which nothing else may need so far. Returns `false` if the ref is
    /// not at `expected` any more. If collection was faster, the ref gets its content `before` back.
    pub async fn keep(
        &self,
        key: &str,
        (expected, before): (Option<&CasToken>, Option<Bytes>),
        body: Bytes,
        commit: &CommitId,
    ) -> Result<bool> {
        let Some(token) = self.refs.swap(key, expected, Some(body)).await? else { return Ok(false) };
        let error = match self.survives(commit).await {
            Ok(true) => return Ok(true),
            Ok(false) => Error::VersionGone(format!("collection just deleted commit {commit}")),
            Err(error) => error,
        };
        // Whoever changed the ref in the meantime has checked its own commit.
        match self.refs.cas(key, Some(&token), before).await {
            Ok(_) => Err(error),
            Err(stuck) => Err(stuck.context(&error.to_string())),
        }
    }

    /// Wait until no collection deletes commits, and tell whether this one is still there.
    async fn survives(&self, commit: &CommitId) -> Result<bool> {
        while let Some(body) = self.refs.get(&key()).await?.body {
            let lease: LeaseRef = decode_cbor(&body)?;
            if self.local().server_time_ms().await? >= lease.until_ms {
                break;
            }
            tokio::time::sleep(POLL).await;
        }
        Ok(self.stored_commit(0, commit).await?.is_some())
    }
}
