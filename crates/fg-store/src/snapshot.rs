//! Catalog snapshots and restore (architecture §100). A snapshot copies the SQLite catalog with
//! `VACUUM INTO` (a read transaction: under WAL, commits go on), compresses it with zstd on a
//! blocking thread and uploads `_catalog/snapshots/<seq>.sqlite.zst` holding no lock. Then
//! `_catalog/head.json` advances by conditional write only: a writer that loses the race, or
//! finds a newer head, leaves the winner's. Restore takes the head's snapshot and runs
//! `PRAGMA quick_check` before handing the file over. A Postgres catalog keeps its own backups.

use crate::Ctx;
use crate::catalog::{Catalog, Pool, on};
use crate::lease::{put_if, read_tagged};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use bytes::Bytes;
use fg_model::ids::TableId;
use fg_model::{Error, Result};
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, query, query_as};
use std::path::{Path as FsPath, PathBuf};

/// zstd level: fast, as architecture §100 asks (1–3).
const LEVEL: i32 = 3;

#[derive(Serialize, Deserialize)]
struct Head {
    seq: u64,
}

fn head_path() -> Path {
    Path::from("_catalog/head.json")
}

fn snapshot_path(seq: u64) -> Path {
    Path::from(format!("_catalog/snapshots/{seq}.sqlite.zst"))
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> std::io::Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.ctx("snapshot")?.ctx("snapshot")
}

/// A whole zstd frame, its size taken from the frame header.
fn unpack(packed: &[u8]) -> std::io::Result<Vec<u8>> {
    let size = zstd::zstd_safe::get_frame_content_size(packed).ok().flatten();
    let size = size.ok_or_else(|| std::io::Error::other("snapshot frame has no size"))?;
    zstd::bulk::decompress(packed, size as usize)
}

/// The seq of the newest complete snapshot, with the head's version.
async fn head(store: &Store) -> Result<Option<(u64, object_store::UpdateVersion)>> {
    let Some((bytes, v)) = read_tagged(store.lance().inner.as_ref(), &head_path()).await? else {
        return Ok(None);
    };
    let head: Head = serde_json::from_slice(&bytes).map_err(|e| Error::Corrupt(format!("head.json: {e}")))?;
    Ok(Some((head.seq, v)))
}

/// Makes `seq` the head unless a newer one is there; a lost race re-reads and decides again.
pub(crate) async fn advance(store: &Store, seq: u64) -> Result<bool> {
    loop {
        let current = head(store).await?;
        if current.as_ref().is_some_and(|(s, _)| *s >= seq) {
            return Ok(false);
        }
        let bytes = Bytes::from(serde_json::to_vec(&Head { seq }).expect("heads serialize"));
        if put_if(store.lance().inner.as_ref(), &head_path(), bytes, current.map(|c| c.1).as_ref())
            .await?
            .is_some()
        {
            return Ok(true);
        }
    }
}

/// Snapshot `seq` of the catalog; once it is the head, snapshot `seq − 1` is deleted.
pub async fn snapshot(cat: &Catalog, store: &Store, seq: u64) -> Result<()> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(()) };
    let covered = counter(cat, "edits").await?;
    let nanos = std::time::SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970").as_nanos();
    let copy = std::env::temp_dir().join(format!("fg-snapshot-{}-{seq}-{nanos}.sqlite", std::process::id()));
    let into = copy.to_str().ok_or_else(|| Error::Invalid(format!("temp path {copy:?}")))?.to_owned();
    query("VACUUM INTO $1").bind(into).execute(pool).await.ctx("snapshot")?;
    let bytes = blocking(move || {
        let raw = std::fs::read(&copy);
        let _ = std::fs::remove_file(&copy);
        zstd::bulk::compress(&raw?, LEVEL)
    });
    store.put(&snapshot_path(seq), Bytes::from(bytes.await?)).await?;
    if advance(store, seq).await? && seq > 1 {
        let _ = store.delete(vec![snapshot_path(seq - 1)]).await; // the head no longer needs it
    }
    let old: Vec<Path> = listed(store).await?.into_iter().filter(|r| r.0 < covered).map(|r| r.1).collect();
    if !old.is_empty() {
        store.delete(old).await?; // the head holds them
    }
    Ok(())
}

/// Edit object `round` of the log: catalog edits no table manifest records.
fn edits_path(round: u64) -> Path {
    Path::from(format!("_catalog/edits/{round:020}.json"))
}

/// Records catalog `edits`, applied already, as round `round` of the edit log, then raises the
/// catalog's high-water past it: recovery replays only the objects a snapshot does not cover.
pub async fn log(store: &Store, cat: &Catalog, round: u64, edits: &[(TableId, CatalogEdit)]) -> Result<()> {
    let body = serde_json::to_vec(edits).map_err(|e| Error::Invalid(format!("edit log: {e}")))?;
    store.put(&edits_path(round), Bytes::from(body)).await?;
    raise(cat, "edits", round + 1).await
}

/// The edit log from round `from` on, in order.
pub(crate) async fn logged(store: &Store, from: u64) -> Result<Vec<(u64, Vec<(TableId, CatalogEdit)>)>> {
    let mut out = vec![];
    for (round, path) in listed(store).await?.into_iter().filter(|r| r.0 >= from) {
        let size = store.head(&path).await?.ok_or_else(|| Error::Corrupt(format!("{path} is missing")))?;
        let bytes = store.get(&path, 0..size).await?;
        let edits = serde_json::from_slice(&bytes).map_err(|e| Error::Corrupt(format!("{path}: {e}")))?;
        out.push((round, edits));
    }
    Ok(out)
}

async fn listed(store: &Store) -> Result<Vec<(u64, Path)>> {
    use futures::TryStreamExt;
    let objects = store.lance().inner.list(Some(&Path::from("_catalog/edits")));
    let metas: Vec<_> = objects.try_collect().await.ctx("edit log")?;
    let round = |m: &object_store::ObjectMeta| m.location.filename()?.strip_suffix(".json")?.parse().ok();
    let mut out: Vec<(u64, Path)> =
        metas.iter().filter_map(|m| Some((round(m)?, m.location.clone()))).collect();
    out.sort();
    Ok(out)
}

/// Counter `name` of `cat`: its next value (1 when unused).
pub(crate) async fn counter(cat: &Catalog, name: &str) -> Result<u64> {
    let sql = "SELECT next FROM counters WHERE name = $1";
    let next: Option<(i64,)> =
        on!(cat, p => query_as(sql).bind(name).fetch_optional(p).await).ctx("catalog")?;
    Ok(next.map_or(1, |n| n.0 as u64))
}

/// Raises counter `name` of `cat` to `next`, never lowering it.
pub(crate) async fn raise(cat: &Catalog, name: &str, next: u64) -> Result<()> {
    let sql = "INSERT INTO counters (name, next) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE
        SET next = CASE WHEN counters.next < excluded.next THEN excluded.next ELSE counters.next END";
    let next = i64::try_from(next).map_err(|_| Error::Invalid(format!("counter {name}: {next}")))?;
    on!(cat, p => query(sql).bind(name).bind(next).execute(p).await.map(drop)).ctx("catalog")
}

/// Restores the head's snapshot into `dir` and checks it; `None` when the store has none.
pub async fn restore(store: &Store, dir: &FsPath) -> Result<Option<PathBuf>> {
    let Some((seq, _)) = head(store).await? else { return Ok(None) };
    let path = snapshot_path(seq);
    let size = store.head(&path).await?.ok_or_else(|| Error::Corrupt(format!("{path} is missing")))?;
    let packed = store.get(&path, 0..size).await?;
    let file = dir.join("catalog.sqlite");
    let target = file.clone();
    blocking(move || std::fs::write(&target, unpack(&packed)?)).await?;
    let url = format!("sqlite://{}", file.display());
    let mut db = SqliteConnection::connect(&url).await.ctx("restore")?;
    let (check,): (String,) = query_as("PRAGMA quick_check").fetch_one(&mut db).await.ctx("restore")?;
    if check != "ok" {
        return Err(Error::Corrupt(format!("snapshot {seq}: {check}")));
    }
    Ok(Some(file))
}

/// A fresh host's catalog: when SQLite catalog `cat` holds nothing yet and the store has a
/// snapshot, the head's snapshot replaces its file and `reconcile` re-adopts the rounds after it;
/// any other catalog comes back as it is.
pub async fn recover(cat: Catalog, store: &Store) -> Result<Catalog> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(cat) };
    let used = "SELECT (SELECT count(*) FROM counters) + (SELECT count(*) FROM tables)
        + (SELECT count(*) FROM tokens) + (SELECT count(*) FROM jobs)";
    let (n,): (i64,) = query_as(used).fetch_one(pool).await.ctx("recover")?;
    if n > 0 || head(store).await?.is_none() {
        return Ok(cat);
    }
    let (_, _, file): (i64, String, String) =
        query_as("PRAGMA database_list").fetch_one(pool).await.ctx("recover")?;
    pool.close().await;
    let file = PathBuf::from(file);
    for end in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", file.display()));
    }
    let dir = file.parent().ok_or_else(|| Error::Invalid(format!("catalog {}", file.display())))?;
    let restored = restore(store, dir).await?.ok_or_else(|| Error::Corrupt("head.json is gone".into()))?;
    if restored != file {
        return Err(Error::Invalid(format!("restore wrote {restored:?}, the catalog is {file:?}")));
    }
    let cat = Catalog::open(file.to_str().ok_or_else(|| Error::Invalid(format!("{file:?}")))?).await?;
    crate::reconcile::reconcile(store, &cat).await?;
    Ok(cat)
}

#[cfg(test)]
#[path = "tests/snapshot.rs"]
mod tests;
