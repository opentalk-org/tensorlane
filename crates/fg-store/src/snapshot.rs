//! Catalog snapshots and restore (architecture §100). A snapshot copies the SQLite catalog with
//! `VACUUM INTO` (a read transaction: under WAL, commits go on), compresses it with zstd on a
//! blocking thread and uploads `_catalog/snapshots/<seq>.sqlite.zst` holding no lock. Then
//! `_catalog/head.json` advances by conditional write only: a writer that loses the race, or
//! finds a newer head, leaves the winner's. Restore takes the head's snapshot and runs
//! `PRAGMA quick_check` before handing the file over. A Postgres catalog keeps its own backups.

use crate::Ctx;
use crate::catalog::{Advance, Catalog, Pool, RoundRecord, on};
use crate::lease::{put_if, read_tagged};
use crate::objstore::Store;
use crate::tables;
use bytes::Bytes;
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{File, VersionKind};
use fg_model::{Error, Result};
use lance::table::format::{Fragment, Manifest};
use lance_table::io::commit::{ManifestNamingScheme, write_manifest_file_to_path};
use lance_table::io::manifest::read_manifest;
use object_store::ObjectStoreExt;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, query, query_as};
use std::collections::BTreeMap;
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

/// Snapshot `seq` of the catalog.
pub async fn snapshot(cat: &Catalog, store: &Store, seq: u64) -> Result<()> {
    let Pool::Lite(pool) = &cat.pool else { return Ok(()) };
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
    advance(store, seq).await.map(drop)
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

/// A Lance version of `table` past its catalog head, with the round and job its manifest records.
struct Past {
    table: TableId,
    version: u64,
    round: Option<u64>,
    /// `fg.tables`: how many tables the round wrote a manifest for, when recorded.
    tables: Option<usize>,
    job: Option<JobId>,
    manifest: Manifest,
}

impl Past {
    fn kind(&self) -> VersionKind {
        if self.job.is_some() { VersionKind::Job } else { VersionKind::Edit }
    }
}

fn manifest_path(store: &Store, t: TableId, v: u64) -> Path {
    ManifestNamingScheme::V2.manifest_path(&Path::from(store.table_path(t)), v)
}

/// Every Lance version of `t` after `from`, in order.
async fn past(store: &Store, t: TableId, from: u64) -> Result<Vec<Past>> {
    let mut out = vec![];
    for version in from + 1.. {
        let path = manifest_path(store, t, version);
        if store.head(&path).await?.is_none() {
            return Ok(out);
        }
        let manifest = read_manifest(store.lance(), &path, None).await.ctx("manifest")?;
        let meta = |k: &str| manifest.table_metadata.get(k).cloned();
        let (round, job) =
            (meta("fg.round").and_then(|r| r.parse().ok()), meta("fg.job").and_then(|j| j.parse().ok()));
        let tables = meta("fg.tables").and_then(|n| n.parse().ok());
        out.push(Past { table: t, version, round, tables, job, manifest });
    }
    unreachable!("versions are finite")
}

/// The catalog rows of version `p` over the fragments before it (`prev`), or `None` when one of
/// its new files is missing from the store (its round never completed).
async fn adopt(
    store: &Store,
    p: &Past,
    prev: &[Fragment],
    to: u64,
) -> Result<Option<(Vec<File>, Vec<FileId>)>> {
    let known = |id: u64| prev.iter().find(|f| f.id == id);
    let mut files = vec![];
    for f in p.manifest.fragments.iter() {
        if let Some(old) = known(f.id) {
            let changed = f.deletion_file.as_ref().is_some_and(|d| Some(d) != old.deletion_file.as_ref());
            if changed && tables::deletions(store, p.table, f).await.is_err() {
                return Ok(None);
            }
            continue;
        }
        let mut size = 0;
        for d in &f.files {
            let path = tables::file_path(store, p.table, d.path.trim_end_matches(".lance"));
            let Some(n) = store.head(&path).await? else { return Ok(None) };
            size += n;
        }
        let (id, rows) = (FileId(f.id), f.physical_rows.unwrap_or(0) as u64);
        let (column_name, op_key, value_type, extra) = (None, None, None, "[]".to_owned());
        let (tail_start, tail_end, retired, table_id) = (0, 0, None, p.table);
        let version = to;
        files.push(File {
            table_id,
            id,
            fragment: id,
            column_name,
            op_key,
            value_type,
            version,
            rows,
            tail_start,
            tail_end,
            size,
            retired,
            extra,
        });
    }
    let gone = prev.iter().filter(|f| !p.manifest.fragments.iter().any(|n| n.id == f.id));
    Ok(Some((files, gone.map(|f| FileId(f.id)).collect())))
}

/// Re-adopts rounds the snapshot missed (O-D11): the Lance versions past each catalog head whose
/// manifests record `fg.round`, in round order, a round at a time, once a HEAD finds every file
/// it added. A missing file, or a manifest without a round, stops adoption there; each Lance
/// version past the reconciled head is then rewritten with the head's content (removed when the
/// table has no head), so the next commit builds on the head. Adopted data files carry no key-map
/// tail: their `_id` runs are not probeable until compaction rewrites them. Returns the rounds
/// re-adopted.
pub async fn reconcile(store: &Store, cat: &Catalog) -> Result<u64> {
    let (mut heads, mut prev, mut rounds) =
        (BTreeMap::new(), BTreeMap::new(), BTreeMap::<u64, Vec<Past>>::new());
    let (mut stale, mut seen) = (vec![], BTreeMap::new());
    for t in cat.tables().await? {
        let head = cat.head_row(t.id).await?.map(|h| (h.version, h.lance));
        let lance = head.map_or(0, |h| h.1);
        let fragments = match lance {
            0 => vec![],
            v => store.manifest(t.id, v).await?.fragments.to_vec(),
        };
        let mut all = past(store, t.id, lance).await?;
        for p in &all {
            let ids = p.manifest.fragments.iter().map(|f| f.id);
            raise(&mut seen, "files", ids.chain(p.manifest.max_fragment_id.map(u64::from)).max());
            raise(&mut seen, "rounds", p.round);
            raise(&mut seen, "jobs", p.job.map(|j| j.0));
        }
        let cut = all.iter().position(|p| p.round.is_none()).unwrap_or(all.len());
        stale.extend(all.iter().skip(cut).map(|p| (t.id, p.version)));
        for p in all.drain(..cut) {
            rounds.entry(p.round.expect("before the cut")).or_default().push(p);
        }
        heads.insert(t.id, head);
        prev.insert(t.id, fragments);
    }
    let mut adopted = 0;
    let mut stopped = false;
    for (round, ps) in rounds {
        // A round whose manifests did not all land is not adopted, nor is any round after it.
        stopped |= ps.iter().any(|p| p.tables.is_some_and(|n| n != ps.len()));
        if stopped {
            stale.extend(ps.iter().map(|p| (p.table, p.version)));
            continue;
        }
        let mut record = RoundRecord { round, ..Default::default() };
        for p in &ps {
            let from = heads[&p.table].map(|h| h.0);
            let to = from.map_or(1, |v| v + 1);
            let Some((files, gone)) = adopt(store, p, &prev[&p.table], to).await? else {
                stopped = true;
                break;
            };
            let rows = files.iter().map(|f| f.rows).sum();
            let (table, lance, kind, coverage) = (p.table, Some(p.version), p.kind(), vec![]);
            record.advances.push(Advance { table, from, to, lance, kind, rows, job: p.job, files, coverage });
            record.retired.extend(gone.into_iter().map(|f| (p.table, f)));
        }
        if stopped {
            stale.extend(ps.iter().map(|p| (p.table, p.version)));
            continue;
        }
        cat.commit(&record).await?;
        for (p, a) in ps.iter().zip(&record.advances) {
            heads.insert(p.table, Some((a.to, p.version)));
            prev.insert(p.table, p.manifest.fragments.to_vec());
        }
        adopted += 1;
    }
    for (t, v) in stale {
        let path = manifest_path(store, t, v);
        match heads[&t] {
            None => store.lance().inner.delete(&path).await.ctx("reconcile")?,
            Some((_, lance)) => {
                let mut head = read_manifest(store.lance(), &manifest_path(store, t, lance), None)
                    .await
                    .ctx("manifest")?;
                head.version = v;
                write_manifest_file_to_path(store.lance(), &mut head, None, &path, None)
                    .await
                    .ctx("reconcile")?;
            }
        }
    }
    // Ids the lost rounds used are never handed out again: data files are named by their id.
    let sql = "INSERT INTO counters (name, next) VALUES ($1, $2) ON CONFLICT (name) DO UPDATE
        SET next = CASE WHEN counters.next < excluded.next THEN excluded.next ELSE counters.next END";
    for (name, max) in seen {
        let next = i64::try_from(max + 1).expect("ids fit i64");
        on!(cat, p => query(sql).bind(name).bind(next).execute(p).await.map(drop)).ctx("reconcile")?;
    }
    Ok(adopted)
}

fn raise(seen: &mut BTreeMap<&'static str, u64>, name: &'static str, id: Option<u64>) {
    if let Some(id) = id {
        let max = seen.entry(name).or_insert(id);
        *max = id.max(*max);
    }
}

#[cfg(test)]
#[path = "tests/snapshot.rs"]
mod tests;
