//! Store catalog tags, leases, store lock, and SQLite snapshot/restore (`_catalog/snapshot.sqlite.zst`).

use crate::Ctx;
use crate::commit::StoreCatalog;
use crate::compact::truncate_commits_before;
use crate::objstore::{Store, store_error};
use crate::store::{zstd_pack, zstd_unpack};
use bytes::Bytes;
use fg_model::Result;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjPath;
use sqlx::{Row, query};
use std::path::Path;

pub const SNAPSHOT_PATH: &str = "_catalog/snapshot.sqlite.zst";

fn random_hex(n: usize) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CTR: AtomicU64 = AtomicU64::new(0);
    let t =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos() as u64);
    let v = t ^ CTR.fetch_add(1, Ordering::Relaxed).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    format!("{v:016x}")[..n.min(16)].to_owned()
}

impl StoreCatalog {
    pub async fn set_tag(&self, tag: &str, job_id: &str) -> Result<()> {
        query("INSERT OR REPLACE INTO tags (tag, job_id) VALUES (?1, ?2)")
            .bind(tag)
            .bind(job_id)
            .execute(&self.pool)
            .await
            .ctx("set_tag")?;
        self.mark_dirty();
        Ok(())
    }

    pub async fn tag_job(&self, tag: &str) -> Result<Option<String>> {
        let row = query("SELECT job_id FROM tags WHERE tag = ?1")
            .bind(tag)
            .fetch_optional(&self.pool)
            .await
            .ctx("tag_job")?;
        Ok(row.map(|r| r.get(0)))
    }

    /// Snapshots SQLite via `VACUUM INTO`, Zstd-compresses to `_catalog/snapshot.sqlite.zst`,
    /// and truncates `_commits/` strictly before `last_commit_seq`.
    pub async fn snapshot_sqlite(&self, store: &Store) -> Result<u64> {
        let cur = self.last_commit_seq().await?;
        let dgen = self.dirty_gen.load(std::sync::atomic::Ordering::Acquire);
        if dgen == self.snapped_gen.load(std::sync::atomic::Ordering::Acquire)
            && cur == self.last_snapped.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Ok(cur);
        }
        let tmp =
            std::env::temp_dir().join(format!("fg-snap-{}-{}.sqlite", std::process::id(), random_hex(8)));
        let tmp_str = tmp.to_string_lossy().into_owned();
        let last_seq = {
            let _guard = self.commit_lock.lock().await;
            let res = query("VACUUM INTO ?1").bind(&tmp_str).execute(&self.pool).await;
            if let Err(e) = res {
                let _ = tokio::fs::remove_file(&tmp).await;
                return Err(e).ctx("vacuum snapshot");
            }
            self.last_commit_seq().await?
        };
        let raw = tokio::fs::read(&tmp).await;
        let _ = tokio::fs::remove_file(&tmp).await;
        let raw = raw.ctx("read snapshot")?;
        let packed = tokio::task::spawn_blocking(move || zstd_pack(&raw))
            .await
            .map_err(|e| fg_model::Error::Failed(e.to_string()))??;
        store.put(&ObjPath::from(SNAPSHOT_PATH), Bytes::from(packed)).await?;
        self.snapped_gen.store(dgen, std::sync::atomic::Ordering::Release);
        self.last_snapped.store(last_seq, std::sync::atomic::Ordering::Relaxed);
        if last_seq > 0 {
            truncate_commits_before(store, last_seq).await?;
        }
        Ok(last_seq)
    }

    /// Restores `_catalog/snapshot.sqlite.zst` to `path` if present, returning `true` if restored.
    pub async fn restore_sqlite(store: &Store, path: &Path) -> Result<bool> {
        let raw = match store.inner.get(&ObjPath::from(SNAPSHOT_PATH)).await {
            Ok(res) => res.bytes().await.map_err(store_error)?,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(store_error(e)),
        };
        let bytes = zstd_unpack(&raw)?;
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.ctx("snapshot dir")?;
        }
        let tmp = path.with_extension(format!("tmp-{}", random_hex(6)));
        tokio::fs::write(&tmp, &bytes).await.ctx("write snapshot")?;
        for suffix in ["-wal", "-shm"] {
            let sidecar = format!("{}{suffix}", path.display());
            let _ = tokio::fs::remove_file(sidecar).await;
        }
        tokio::fs::rename(&tmp, path).await.ctx("rename snapshot")?;
        Ok(true)
    }

    pub async fn register_lease(&self, id: &str, s: i64, e: i64) -> Result<()> {
        let q = "INSERT OR REPLACE INTO leases VALUES (?1,?2,?3)";
        query(q).bind(id).bind(s).bind(e).execute(&self.pool).await.ctx("lease").map(|_| ())
    }

    pub async fn release_lease(&self, id: &str) -> Result<()> {
        let q = "DELETE FROM leases WHERE lease_id=?1";
        query(q).bind(id).execute(&self.pool).await.ctx("lease").map(|_| ())
    }

    pub async fn min_active_lease_start_ms(&self, now: i64) -> Result<Option<i64>> {
        let q = "SELECT MIN(started_ms) FROM leases WHERE expires_ms>?1";
        Ok(query(q).bind(now).fetch_one(&self.pool).await.ctx("lease")?.get(0))
    }

    pub async fn acquire_store_lock(&self, h: &str, ep: u64, now: i64, ttl: i64) -> Result<bool> {
        let q = "INSERT INTO store_lock VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE \
                 SET holder=excluded.holder,epoch=excluded.epoch,expires_ms=excluded.expires_ms \
                 WHERE (holder=excluded.holder AND excluded.epoch>=epoch) OR expires_ms<=?4 OR excluded.epoch>epoch";
        let exp = now.saturating_add(ttl);
        let r = query(q).bind(h).bind(ep as i64).bind(exp).bind(now).execute(&self.pool).await;
        Ok(r.ctx("store lock")?.rows_affected() > 0)
    }

    /// Adds live coordinator-tracked `files` (groups & cell edges) and `packs` from the unified catalog DB.
    pub(crate) async fn add_coordinator_live(
        &self,
        live: &mut std::collections::BTreeSet<String>,
    ) -> Result<()> {
        use fg_model::edge::{edge_path, group_path};
        use fg_model::ids::{Domain, Key};
        let has_coord = query("SELECT 1 FROM sqlite_master WHERE type='table' AND name='tables'")
            .fetch_optional(&self.pool)
            .await
            .ctx("check coord tables")?
            .is_some();
        if !has_coord {
            return Ok(());
        }
        let rows = query(
            "SELECT f.table_id, f.id, f.fragment, f.extra FROM files f \
             JOIN tables t ON t.id = f.table_id WHERE f.retired IS NULL AND t.dropped IS NULL",
        )
        .fetch_all(&self.pool)
        .await
        .ctx("coord live files")?;
        for r in rows {
            let (t, id, frag) =
                (r.get::<i64, _>(0) as u64, r.get::<i64, _>(1) as u64, r.get::<i64, _>(2) as u64);
            let extra: String = r.get(3);
            let extra_runs = serde_json::from_str::<Vec<fg_model::part::TailRun>>(&extra).ok();
            if id == frag {
                let gh = extra_runs
                    .and_then(|rs| {
                        rs.into_iter().find_map(|tr| match tr.map {
                            fg_model::part::MapKind::Group(k) => Some(k),
                            _ => None,
                        })
                    })
                    .unwrap_or_else(|| Key::derive(Domain::Group, &[&t.to_le_bytes(), &id.to_le_bytes()]));
                live.insert(group_path(gh));
            } else {
                let (ek, gk) = extra_runs
                    .and_then(|rs| {
                        rs.into_iter().find_map(|tr| match tr.map {
                            fg_model::part::MapKind::Edge { edge, group } => Some((edge, group)),
                            _ => None,
                        })
                    })
                    .unwrap_or_else(|| {
                        (
                            Key::derive(Domain::Cell, &[&t.to_le_bytes(), &id.to_le_bytes()]),
                            Key::derive(Domain::Group, &[&t.to_le_bytes(), &id.to_le_bytes()]),
                        )
                    });
                live.insert(edge_path(ek, gk));
            }
        }
        let pack_rows = query(
            "SELECT id FROM packs WHERE table_id IS NULL \
             OR table_id IN (SELECT DISTINCT f.table_id FROM files f JOIN tables t ON t.id = f.table_id \
                             WHERE f.retired IS NULL AND t.dropped IS NULL AND f.value_type LIKE '%\"at\"%') \
             OR table_id IN (SELECT DISTINCT c.table_id FROM chains c JOIN links l ON l.call_key = c.call_key \
                             JOIN tables t ON t.id = c.table_id WHERE t.dropped IS NULL AND l.state_at IS NOT NULL)",
        )
        .fetch_all(&self.pool)
        .await
        .ctx("coord live packs")?;
        for r in pack_rows {
            live.insert(crate::store::blob_pack_path(r.get::<i64, _>(0) as u64));
        }
        let val_rows = query("SELECT blob FROM \"values\" WHERE blob IS NOT NULL")
            .fetch_all(&self.pool)
            .await
            .ctx("coord live values")?;
        for r in val_rows {
            let raw: String = r.get(0);
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw)
                && let Some(pid) = v.get("pack").and_then(|x| x.as_u64()).filter(|&p| p > 0)
            {
                live.insert(crate::store::blob_pack_path(pid));
            }
        }
        Ok(())
    }

    /// Pins or unpins a recorded run snapshot in `_commits/` + `runs`.
    pub async fn pin_run(&self, store: &Store, run_id: &str, pinned: bool, now: i64) -> Result<()> {
        let Some(row) = query("SELECT project, snapshot_inline, snapshot_path FROM runs WHERE run_id=?1")
            .bind(run_id)
            .fetch_optional(&self.pool)
            .await
            .ctx("pin_run")?
        else {
            return Err(fg_model::Error::NotFound(format!("run `{run_id}`")));
        };
        let project: String = row.get(0);
        let mut inl: Option<Vec<u8>> = row.get(1);
        let mut sp: Option<String> = row.get(2);
        if let Some(raw) = inl.as_ref().filter(|b| b.len() > fg_model::edge::INLINE_SNAPSHOT_MAX) {
            let path = format!("runs/{run_id}.cbor");
            store.put(&ObjPath::from(path.as_str()), Bytes::copy_from_slice(raw)).await?;
            inl = None;
            sp = Some(path);
        }
        let op = fg_model::edge::CommitOp::RecordRun {
            run_id: run_id.into(),
            project,
            snapshot_inline: inl,
            snapshot_path: sp,
            pinned,
        };
        self.commit(store, vec![op], now).await.map(|_| ())
    }

    /// 2-phase fenced global GC over `groups/`, `edges/`, `epacks/`, `blobs/`, `deletions/`
    /// against the unified catalog's live container set.
    pub async fn gc_live_global(
        &self,
        store: &Store,
        now: i64,
        ret: i64,
        lease: Option<i64>,
        budget: fg_model::edge::GcBudget,
        dry: bool,
    ) -> Result<crate::compact::GcReport> {
        let owned = list_owned_prefixes(store, &["groups", "edges", "epacks", "blobs", "deletions"]).await?;
        let live = self.all_live_containers_with_store(store).await?;
        let l = match lease {
            Some(v) => Some(v),
            None => self.min_active_lease_start_ms(now).await?,
        };
        crate::compact::execute_fenced_gc_budgeted(store, self, &owned, &live, now, ret, l, dry, budget).await
    }
    pub async fn supergroup_epacks(&self, sg: &str) -> Result<std::collections::BTreeMap<String, String>> {
        let q = "SELECT edge, epack_ref FROM supergroup_epacks WHERE supergroup=?1";
        Ok(self.all_k(q, sg).await?.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }
    pub async fn prune_tombstones(&self, refs: &[String]) -> Result<()> {
        let mut tx = self.pool.begin().await.ctx("prune")?;
        for r in refs {
            query("DELETE FROM tombstones WHERE container_ref=?1")
                .bind(r)
                .execute(&mut *tx)
                .await
                .ctx("prune")?;
        }
        tx.commit().await.ctx("prune")
    }
    pub async fn source_groups(&self, source_id: &str) -> Result<Vec<crate::commit::SourceGroup>> {
        use fg_model::edge::DelBitmap;
        let q = "SELECT seq, group_hash, del_seq, del_bitmap, del_ref FROM sources WHERE source_id=?1 ORDER BY seq ASC";
        self.all_k(q, source_id)
            .await?
            .into_iter()
            .map(|r| {
                let del_bitmap = match (r.get::<Option<String>, _>(4), r.get::<Option<Vec<u8>>, _>(3)) {
                    (Some(h), _) => crate::commit::parse_del_ref(&h)
                        .map(|(hash, count)| DelBitmap::Spilled { hash, count })?,
                    (None, Some(b)) => DelBitmap::from_offsets(crate::store::decode_roaring(&b)?),
                    _ => DelBitmap::Empty,
                };
                Ok(crate::commit::SourceGroup {
                    seq: r.get::<i64, _>(0) as u64,
                    group: r.get::<String, _>(1).parse()?,
                    del_seq: r.get::<i64, _>(2) as u64,
                    del_bitmap,
                })
            })
            .collect()
    }
}

pub async fn list_owned_prefixes(store: &Store, prefixes: &[&str]) -> Result<Vec<(String, i64)>> {
    use futures::TryStreamExt;
    let mut owned = Vec::new();
    for &pfx in prefixes {
        let st = store.inner.list(Some(&ObjPath::from(pfx)));
        let items: Vec<_> = st.try_collect().await.map_err(store_error)?;
        for m in items {
            owned.push((m.location.to_string(), m.last_modified.timestamp_millis()));
        }
    }
    Ok(owned)
}

#[cfg(test)]
#[path = "tests/fleet.rs"]
mod tests;
