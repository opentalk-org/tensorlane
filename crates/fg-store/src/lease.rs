//! The store lease `_coordinator.lock` (architecture §98): one coordinator owns a store. It is
//! taken by conditional PUT (create when missing, replace at the read version when expired or
//! forced) and records the holder, its host and pid, `started_at`, `renewed_at` and `ttl_s`.
//! The holder renews every `RENEW` by a conditional PUT at the version it last wrote, outside any
//! commit lock; a renewal that loses the race marks the lease lost. A holder commits only while
//! `check` passes: the lease is not lost and less than `TTL − MARGIN` has passed since the last
//! renewal, so it stops before another coordinator may take over. Release deletes the lock.
//!
//! Stores without conditional replace (the local file system) fall back to plain overwrites; there
//! a renewal reads the lock first, so a displaced holder still stops at its next renewal.

use crate::objstore::Store;
use bytes::Bytes;
use fg_model::{Error, Result};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const TTL: Duration = Duration::from_secs(30);
pub const RENEW: Duration = Duration::from_secs(10);
/// How long before expiry a holder stops committing.
pub const MARGIN: Duration = Duration::from_secs(5);

/// Time since some fixed origin, shared by every holder of a store (tests pass a fake clock).
pub type Clock = Arc<dyn Fn() -> Duration + Send + Sync>;

/// The wall clock.
pub fn wall() -> Clock {
    Arc::new(|| std::time::SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970"))
}

/// Who holds `_coordinator.lock`.
pub struct Holder {
    pub id: String,
    pub addr: String,
    pub clock: Clock,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Lock {
    coordinator_id: String,
    host: String,
    addr: String,
    pid: u32,
    started_at: u64,
    renewed_at: u64,
    ttl_s: u64,
}

/// A held store lease.
pub struct StoreLease {
    store: Arc<dyn ObjectStore>,
    clock: Clock,
    state: Mutex<State>,
}

struct State {
    lock: Lock,
    version: Option<UpdateVersion>,
    lost: Option<String>,
}

fn path() -> Path {
    Path::from("_coordinator.lock")
}

fn failed(e: object_store::Error) -> Error {
    Error::Transient(format!("store lease: {e}"))
}

fn micros(d: Duration) -> u64 {
    d.as_micros() as u64
}

/// Writes `bytes` to `path` if the object is still at `prev` (missing when `None`); `Ok(None)` when
/// another writer got there first.
pub(crate) async fn put_if(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Bytes,
    prev: Option<&UpdateVersion>,
) -> Result<Option<UpdateVersion>> {
    let put = match conditional(store, path, bytes.clone(), prev).await {
        Err(object_store::Error::NotImplemented { .. }) => store.put(path, bytes.into()).await,
        put => put,
    };
    outcome(put)
}

async fn conditional(
    store: &dyn ObjectStore,
    path: &Path,
    bytes: Bytes,
    prev: Option<&UpdateVersion>,
) -> object_store::Result<object_store::PutResult> {
    let mode = prev.map_or(PutMode::Create, |v| PutMode::Update(v.clone()));
    store.put_opts(path, bytes.into(), PutOptions::from(mode)).await
}

fn outcome(put: object_store::Result<object_store::PutResult>) -> Result<Option<UpdateVersion>> {
    match put {
        Ok(r) => Ok(Some(UpdateVersion { e_tag: r.e_tag, version: r.version })),
        Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => Ok(None),
        Err(e) => Err(failed(e)),
    }
}

/// The bytes of `path` and their version; `None` when missing.
pub(crate) async fn read_tagged(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<Option<(Bytes, UpdateVersion)>> {
    let got = match store.get(path).await {
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        got => got.map_err(failed)?,
    };
    let version = UpdateVersion { e_tag: got.meta.e_tag.clone(), version: got.meta.version.clone() };
    Ok(Some((got.bytes().await.map_err(failed)?, version)))
}

fn body(lock: &Lock) -> Bytes {
    Bytes::from(serde_json::to_vec(lock).expect("locks serialize"))
}

async fn put(
    store: &dyn ObjectStore,
    lock: &Lock,
    prev: Option<&UpdateVersion>,
) -> Result<Option<UpdateVersion>> {
    put_if(store, &path(), body(lock), prev).await
}

async fn read(store: &dyn ObjectStore) -> Result<Option<(Lock, UpdateVersion)>> {
    let Some((bytes, version)) = read_tagged(store, &path()).await? else { return Ok(None) };
    let lock =
        serde_json::from_slice(&bytes).map_err(|e| Error::Corrupt(format!("_coordinator.lock: {e}")))?;
    Ok(Some((lock, version)))
}

/// Takes the store lease. A live lease of another holder is refused with its identity unless
/// `force`, which takes it over (the old holder's next renewal fails, so it stops committing).
pub async fn acquire(store: &Store, holder: Holder, force: bool) -> Result<StoreLease> {
    let inner = store.lance().inner.clone();
    let now = micros((holder.clock)());
    let host = std::env::var("HOSTNAME").unwrap_or_default();
    let lock = Lock {
        coordinator_id: holder.id,
        host,
        addr: holder.addr,
        pid: std::process::id(),
        started_at: now,
        renewed_at: now,
        ttl_s: TTL.as_secs(),
    };
    // A released or never-held lock: one conditional create takes it.
    if let Some(version) = put(inner.as_ref(), &lock, None).await? {
        let state = Mutex::new(State { lock, version: Some(version), lost: None });
        return Ok(StoreLease { store: inner, clock: holder.clock, state });
    }
    let prev = match read(inner.as_ref()).await? {
        None => None,
        Some((old, v)) => {
            let live = now < old.renewed_at + old.ttl_s * 1_000_000;
            if live && !force && old.coordinator_id != lock.coordinator_id {
                let (id, host, addr) = (old.coordinator_id, old.host, old.addr);
                return Err(Error::Denied(format!(
                    "the store is owned by coordinator {id} on {host} ({addr})"
                )));
            }
            Some(v)
        }
    };
    let Some(version) = put(inner.as_ref(), &lock, prev.as_ref()).await? else {
        return Err(Error::Denied("another coordinator took the store lease first".into()));
    };
    let state = Mutex::new(State { lock, version: Some(version), lost: None });
    Ok(StoreLease { store: inner, clock: holder.clock, state })
}

impl StoreLease {
    /// Renews the lease: one conditional PUT at the version this holder last wrote; a lost race
    /// loses the lease. A store without conditional replace reads the lock back first, so a
    /// displaced holder still stops.
    pub async fn renew(&self) -> Result<()> {
        let (lock, prev) = {
            let s = self.state.lock().unwrap();
            if let Some(why) = &s.lost {
                return Err(Error::Denied(why.clone()));
            }
            (Lock { renewed_at: micros((self.clock)()), ..s.lock.clone() }, s.version.clone())
        };
        let (store, bytes) = (self.store.as_ref(), body(&lock));
        let written = match conditional(store, &path(), bytes.clone(), prev.as_ref()).await {
            Err(object_store::Error::NotImplemented { .. }) => match read(store).await? {
                Some((held, _)) if held.coordinator_id == lock.coordinator_id => {
                    outcome(store.put(&path(), bytes.into()).await)
                }
                _ => Ok(None),
            },
            put => outcome(put),
        };
        let mut s = self.state.lock().unwrap();
        match written {
            Ok(Some(v)) => {
                (s.lock, s.version) = (lock, Some(v));
                Ok(())
            }
            Ok(None) => {
                let why = "the store lease was taken over".to_owned();
                s.lost = Some(why.clone());
                Err(Error::Denied(why))
            }
            Err(e) => Err(e),
        }
    }

    /// Fails unless this holder may commit now.
    pub fn check(&self) -> Result<()> {
        let s = self.state.lock().unwrap();
        if let Some(why) = &s.lost {
            return Err(Error::Denied(why.clone()));
        }
        let age = micros((self.clock)()).saturating_sub(s.lock.renewed_at);
        if age >= micros(TTL - MARGIN) {
            return Err(Error::Denied("the store lease is about to expire".into()));
        }
        Ok(())
    }

    /// Renews every `RENEW` (transient failures retry each second) and returns why the lease
    /// ended: a refused renewal, or no renewal for `TTL − MARGIN`. Its holder then stops.
    pub async fn heartbeat(self: Arc<Self>) -> Error {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut renewed = std::time::Instant::now();
        loop {
            tick.tick().await;
            if renewed.elapsed() >= RENEW {
                match self.renew().await {
                    Ok(()) => renewed = std::time::Instant::now(),
                    Err(e @ Error::Denied(_)) => return e,
                    Err(_) => {}
                }
            }
            if let Err(e) = self.check() {
                return e;
            }
        }
    }

    /// Releases the lease (clean shutdown): deletes the lock if this holder still owns it.
    pub async fn release(self) -> Result<()> {
        let mine = read(self.store.as_ref()).await?;
        let id = self.state.lock().unwrap().lock.coordinator_id.clone();
        match mine {
            Some((lock, _)) if lock.coordinator_id == id => self.store.delete(&path()).await.map_err(failed),
            _ => Ok(()),
        }
    }
}

/// Claims the store root for `project`: the marker `_fieldgraph.json` records the layout version
/// (5) and the one project the root holds; another project fails naming the owner.
pub async fn claim(store: &Store, project: &str) -> Result<()> {
    if store.claimed.get().is_some_and(|p| p == project) {
        return Ok(()); // requests.md `open.cluster`: a held root is not read again
    }
    claim_marker(store, project).await?;
    drop(store.claimed.set(project.to_owned()));
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RefEntry {
    pub name: String,
    pub run_id: String,
    pub kind: String,
    pub updated_ms: i64,
}

impl crate::commit::StoreCatalog {
    pub async fn set_ref(
        &self,
        store: &Store,
        name: &str,
        run_id: &str,
        kind: &str,
        now_ms: i64,
    ) -> Result<()> {
        let op = fg_model::edge::CommitOp::SetRef {
            name: name.to_owned(),
            run_id: run_id.to_owned(),
            kind: kind.to_owned(),
        };
        self.commit(store, vec![op], now_ms).await?;
        Ok(())
    }

    pub async fn delete_ref(&self, store: &Store, name: &str, now_ms: i64) -> Result<()> {
        self.commit(store, vec![fg_model::edge::CommitOp::DeleteRef { name: name.to_owned() }], now_ms)
            .await?;
        Ok(())
    }

    pub async fn resolve_ref(&self, name: &str) -> Result<Option<String>> {
        let cands = [name.to_owned(), format!("refs/heads/{name}"), format!("refs/tags/{name}")];
        for c in &cands {
            let row = sqlx::query("SELECT run_id FROM refs WHERE name = ?1")
                .bind(c)
                .fetch_optional(self.pool())
                .await
                .map_err(|e| Error::Failed(format!("resolve_ref: {e}")))?;
            if let Some(r) = row {
                return Ok(Some(sqlx::Row::get(&r, 0)));
            }
        }
        Ok(None)
    }

    pub async fn list_refs(&self, kind: Option<&str>) -> Result<Vec<RefEntry>> {
        let rows = match kind {
            Some(k) => {
                sqlx::query("SELECT name, run_id, kind, updated_ms FROM refs WHERE kind = ?1 ORDER BY name")
                    .bind(k)
                    .fetch_all(self.pool())
                    .await
            }
            None => {
                sqlx::query("SELECT name, run_id, kind, updated_ms FROM refs ORDER BY name")
                    .fetch_all(self.pool())
                    .await
            }
        }
        .map_err(|e| Error::Failed(format!("list_refs: {e}")))?;
        Ok(rows
            .into_iter()
            .map(|r| RefEntry {
                name: sqlx::Row::get(&r, 0),
                run_id: sqlx::Row::get(&r, 1),
                kind: sqlx::Row::get(&r, 2),
                updated_ms: sqlx::Row::get(&r, 3),
            })
            .collect())
    }
}

async fn claim_marker(store: &Store, project: &str) -> Result<()> {
    let (marker, inner) = (Path::from("_fieldgraph.json"), store.lance().inner.clone());
    let mine = Bytes::from(serde_json::json!({ "layout": 5, "project": project }).to_string());
    // One round trip: the read ‖ a create only if still missing, so of two first openers one
    // holds the root. A loser that read before the winner wrote reads again.
    let (inner, marker) = (inner.as_ref(), &marker);
    let found = match futures::try_join!(read_tagged(inner, marker), put_if(inner, marker, mine, None))? {
        (_, Some(_)) => return Ok(()),
        (Some((bytes, _)), None) => bytes,
        (None, None) => read_tagged(inner, marker).await?.map(|r| r.0).unwrap_or_default(),
    };
    let found: serde_json::Value =
        serde_json::from_slice(&found).map_err(|e| Error::Invalid(format!("_fieldgraph.json: {e}")))?;
    match found["project"].as_str() == Some(project) {
        true => Ok(()),
        false => Err(Error::Invalid(format!("this store holds project {}", found["project"]))),
    }
}

#[cfg(test)]
#[path = "tests/lease.rs"]
mod tests;
