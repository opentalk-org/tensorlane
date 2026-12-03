//! Catalog snapshots (`VACUUM INTO` + zstd), conditional head advance, edit log, and restore/recover.

use crate::Ctx;
use crate::catalog::{Catalog, Pool, on};
use crate::lease::{put_if, read_tagged};
use crate::objstore::Store;
use crate::reconcile::CatalogEdit;
use bytes::Bytes;
use fg_model::ids::TableId;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use lance::table::format::Manifest;
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::manifest::read_manifest;
use object_store::{ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, query, query_as, sqlite::SqliteConnectOptions};
use std::path::{Path as FsPath, PathBuf};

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
fn latest_path() -> Path {
    Path::from("_catalog/snapshots/latest")
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> std::io::Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.ctx("snapshot")?.ctx("snapshot")
}

fn unpack(packed: &[u8]) -> std::io::Result<Vec<u8>> {
    let size = zstd::zstd_safe::get_frame_content_size(packed)
        .ok()
        .flatten()
        .ok_or_else(|| std::io::Error::other("snapshot frame has no size"))?;
    zstd::bulk::decompress(packed, size as usize)
}

pub(crate) struct Past {
    pub(crate) table: TableId,
    pub(crate) version: u64,
    pub(crate) round: Option<u64>,
    pub(crate) tables: Option<usize>,
    pub(crate) job: Option<fg_model::ids::JobId>,
    pub(crate) edits: Vec<(TableId, CatalogEdit)>,
    pub(crate) manifest: Manifest,
}

pub(crate) fn manifest_path(store: &Store, t: TableId, v: u64) -> Path {
    ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(t)), v)
}

pub(crate) async fn past(store: &Store, t: TableId, from: u64) -> Result<Vec<Past>> {
    let dir = Path::from(format!("{}/_versions", store.table_path(t)));
    let listed: Vec<_> = store.lance().inner.list(Some(&dir)).try_collect().await.ctx("versions")?;
    let version = |m: &object_store::ObjectMeta| {
        let name = m.location.filename().filter(|n| n.ends_with(".manifest"))?;
        Some((ManifestNamingScheme::V2.parse_version(name)?, m.size))
    };
    let mut versions: Vec<(u64, u64)> = listed.iter().filter_map(version).filter(|v| v.0 > from).collect();
    versions.sort_unstable();
    let run = versions.into_iter().zip(from + 1..).take_while(|((v, _), want)| v == want).map(|(v, _)| v);
    futures::future::try_join_all(run.map(|(version, size)| past_one(store, t, version, size))).await
}

async fn past_one(store: &Store, table: TableId, version: u64, size: u64) -> Result<Past> {
    let path = manifest_path(store, table, version);
    let manifest = read_manifest(store.lance(), &path, Some(size)).await.ctx("manifest")?;
    let meta = |k: &str| manifest.table_metadata.get(k).map(String::as_str);
    let (round, tables, job) = (
        meta("fg.round").and_then(|r| r.parse().ok()),
        meta("fg.tables").and_then(|n| n.parse().ok()),
        meta("fg.job").and_then(|j| j.parse().ok()),
    );
    let edits = meta("fg.catalog")
        .map(serde_json::from_str)
        .transpose()
        .map_err(|e| Error::Corrupt(format!("{path}: fg.catalog: {e}")))?
        .unwrap_or_default();
    Ok(Past { table, version, round, tables, job, edits, manifest })
}

async fn head(store: &Store) -> Result<Option<(u64, object_store::UpdateVersion)>> {
    let Some((bytes, v)) = read_tagged(store.lance().inner.as_ref(), &head_path()).await? else {
        return Ok(None);
    };
    let head: Head = serde_json::from_slice(&bytes).map_err(|e| Error::Corrupt(format!("head.json: {e}")))?;
    Ok(Some((head.seq, v)))
}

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

pub async fn snapshot(cat: &Catalog, store: &Store, seq: u64) -> Result<()> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(()) };
    let (covered, copy) = {
        let mut db = pool.acquire().await.ctx("snapshot")?;
        vacuum_into(cat, &mut db, seq).await?
    };
    upload_snapshot(cat, store, seq, covered, copy).await
}

async fn vacuum_into(cat: &Catalog, db: &mut SqliteConnection, seq: u64) -> Result<(u64, PathBuf)> {
    let covered = counter(cat, "edits").await?;
    let nanos = std::time::SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970").as_nanos();
    let copy = std::env::temp_dir().join(format!("fg-snapshot-{}-{seq}-{nanos}.sqlite", std::process::id()));
    let into = copy.to_str().ok_or_else(|| Error::Invalid(format!("temp path {copy:?}")))?.to_owned();
    query("VACUUM INTO $1").bind(into).execute(&mut *db).await.ctx("snapshot")?;
    Ok((covered, copy))
}

async fn upload_snapshot(cat: &Catalog, store: &Store, seq: u64, covered: u64, copy: PathBuf) -> Result<()> {
    let bytes = blocking(move || {
        let raw = std::fs::read(&copy);
        let _ = std::fs::remove_file(&copy);
        zstd::bulk::compress(&raw?, LEVEL)
    });
    let packed = Bytes::from(bytes.await?);
    store.put(&snapshot_path(seq), packed.clone()).await?;
    if advance(store, seq).await? {
        store.put(&latest_path(), Bytes::from([&seq.to_le_bytes()[..], &packed].concat())).await?;
        if seq > 1 {
            let _ = store.delete(vec![snapshot_path(seq - 1)]).await;
        }
    }
    if counter(cat, "pruned").await? >= covered {
        return Ok(());
    }
    let old: Vec<Path> = listed(store).await?.into_iter().filter(|r| r.0 < covered).map(|r| r.1).collect();
    if !old.is_empty() {
        store.delete(old).await?;
    }
    raise(cat, &[("pruned", covered)]).await
}

#[derive(Debug)]
pub(crate) struct Seen {
    db: SqliteConnection,
    version: Option<i64>,
}

async fn data_version(db: &mut SqliteConnection) -> Result<i64> {
    Ok(query_as::<_, (i64,)>("PRAGMA data_version").fetch_one(db).await.ctx("snapshot")?.0)
}

pub async fn changed(cat: &Catalog, store: &Store) -> Result<()> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(()) };
    let mut seen = cat.seen.lock().await;
    if seen.is_none() {
        let (_, _, file): (i64, String, String) =
            query_as("PRAGMA database_list").fetch_one(pool).await.ctx("snapshot")?;
        let opts =
            SqliteConnectOptions::new().filename(file).synchronous(sqlx::sqlite::SqliteSynchronous::Off);
        *seen =
            Some(Seen { db: SqliteConnection::connect_with(&opts).await.ctx("snapshot")?, version: None });
    }
    let seen = seen.as_mut().expect("opened above");
    if seen.version == Some(data_version(&mut seen.db).await?) {
        return Ok(());
    }
    let seq = cat.reserve("snapshots", 1).await?.start;
    let version = data_version(&mut seen.db).await?;
    let (covered, copy) = vacuum_into(cat, &mut seen.db, seq).await?;
    upload_snapshot(cat, store, seq, covered, copy).await?;
    seen.version = Some(version);
    Ok(())
}

fn edits_path(round: u64) -> Path {
    Path::from(format!("_catalog/edits/{round:020}.json"))
}

pub async fn log(store: &Store, round: u64, edits: &[(TableId, CatalogEdit)]) -> Result<()> {
    let body = serde_json::to_vec(edits).map_err(|e| Error::Invalid(format!("edit log: {e}")))?;
    store.put(&edits_path(round), Bytes::from(body)).await
}

pub(crate) async fn logged(store: &Store, from: u64) -> Result<Vec<(u64, Vec<(TableId, CatalogEdit)>)>> {
    let read = |(round, path): (u64, Path)| async move {
        let bytes = whole(store, &path).await?;
        let edits = serde_json::from_slice(&bytes).map_err(|e| Error::Corrupt(format!("{path}: {e}")))?;
        Ok::<_, Error>((round, edits))
    };
    futures::future::try_join_all(listed(store).await?.into_iter().filter(|r| r.0 >= from).map(read)).await
}

async fn whole(store: &Store, path: &Path) -> Result<Bytes> {
    let got = store.lance().inner.get(path).await.map_err(|e| Error::Corrupt(format!("{path}: {e}")))?;
    got.bytes().await.ctx("store")
}

async fn listed(store: &Store) -> Result<Vec<(u64, Path)>> {
    let metas: Vec<_> =
        store.lance().inner.list(Some(&Path::from("_catalog/edits"))).try_collect().await.ctx("edit log")?;
    let round = |m: &object_store::ObjectMeta| m.location.filename()?.strip_suffix(".json")?.parse().ok();
    let mut out: Vec<(u64, Path)> =
        metas.iter().filter_map(|m| Some((round(m)?, m.location.clone()))).collect();
    out.sort();
    Ok(out)
}

pub(crate) async fn counter(cat: &Catalog, name: &str) -> Result<u64> {
    let sql = "SELECT next FROM counters WHERE name = $1";
    let next: Option<(i64,)> =
        on!(cat, p => query_as(sql).bind(name).fetch_optional(p).await).ctx("catalog")?;
    Ok(next.map_or(1, |n| n.0 as u64))
}

pub(crate) const RAISE: &str = "INSERT INTO counters (name, next) VALUES ($1, $2) ON CONFLICT (name)
    DO UPDATE SET next = CASE WHEN counters.next < excluded.next THEN excluded.next ELSE counters.next END";

pub(crate) async fn raise(cat: &Catalog, counters: &[(&str, u64)]) -> Result<()> {
    let mut next = Vec::with_capacity(counters.len());
    for &(name, n) in counters {
        next.push((name, i64::try_from(n).map_err(|_| Error::Invalid(format!("counter {name}: {n}")))?));
    }
    on!(cat, p => {
        let mut tx = p.begin().await.ctx("catalog")?;
        for (name, n) in &next {
            query(RAISE).bind(*name).bind(*n).execute(&mut *tx).await.ctx("catalog")?;
        }
        tx.commit().await.ctx("catalog")
    })
}

pub async fn restore(store: &Store, dir: &FsPath) -> Result<Option<PathBuf>> {
    let Some(newest) = newest(store).await? else { return Ok(None) };
    restore_at(store, dir, newest).await.map(Some)
}

async fn restore_at(store: &Store, dir: &FsPath, Newest { seq, packed }: Newest) -> Result<PathBuf> {
    let packed = match packed {
        Some(packed) => packed,
        None => whole(store, &snapshot_path(seq)).await?,
    };
    let file = dir.join("catalog.sqlite");
    let target = file.clone();
    blocking(move || std::fs::write(&target, unpack(&packed)?)).await?;
    let mut db = SqliteConnection::connect(&format!("sqlite://{}", file.display())).await.ctx("restore")?;
    let (check,): (String,) = query_as("PRAGMA quick_check").fetch_one(&mut db).await.ctx("restore")?;
    if check != "ok" {
        return Err(Error::Corrupt(format!("snapshot {seq}: {check}")));
    }
    Ok(file)
}

pub struct Newest {
    pub seq: u64,
    packed: Option<Bytes>,
}

pub async fn newest(store: &Store) -> Result<Option<Newest>> {
    let (lance, path) = (store.lance(), latest_path());
    let (head, copy) = futures::try_join!(head(store), read_tagged(lance.inner.as_ref(), &path))?;
    let Some((seq, _)) = head else { return Ok(None) };
    let packed = copy.and_then(|(b, _)| (b.len() >= 8 && b[..8] == seq.to_le_bytes()).then(|| b.slice(8..)));
    Ok(Some(Newest { seq, packed }))
}

pub async fn recover(cat: Catalog, store: &Store, newest: Option<Newest>) -> Result<Catalog> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(cat) };
    let used = "SELECT (SELECT count(*) FROM counters) + (SELECT count(*) FROM tables)
        + (SELECT count(*) FROM tokens) + (SELECT count(*) FROM jobs)";
    let (n,): (i64,) = query_as(used).fetch_one(pool).await.ctx("recover")?;
    let Some(newest) = newest.filter(|_| n == 0) else { return Ok(cat) };
    let (_, _, file): (i64, String, String) =
        query_as("PRAGMA database_list").fetch_one(pool).await.ctx("recover")?;
    pool.close().await;
    let file = PathBuf::from(file);
    for end in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{end}", file.display()));
    }
    let dir = file.parent().ok_or_else(|| Error::Invalid(format!("catalog {}", file.display())))?;
    let restored = restore_at(store, dir, newest).await?;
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
