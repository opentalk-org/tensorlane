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

    /// Adds live coordinator-tracked `packs` (bundles + active sources/chains), checkpoint `links`,
    /// and `"values"` blob packs from the unified VE catalog DB (zero legacy `tables`/`files` reads).
    pub(crate) async fn add_coordinator_live(
        &self,
        live: &mut std::collections::BTreeSet<String>,
    ) -> Result<()> {
        let has_packs = query("SELECT 1 FROM sqlite_master WHERE type='table' AND name='packs'")
            .fetch_optional(&self.pool)
            .await
            .ctx("check packs table")?
            .is_some();
        if !has_packs {
            return Ok(());
        }
        let pack_rows = query(
            "SELECT id FROM packs WHERE owner_ref IS NULL \
             OR owner_ref IN (SELECT DISTINCT source_id FROM sources) \
             OR owner_ref IN (SELECT DISTINCT owner_edge FROM chains)",
        )
        .fetch_all(&self.pool)
        .await
        .ctx("coord live packs")?;
        for r in pack_rows {
            live.insert(crate::store::blob_pack_path(r.get::<i64, _>(0) as u64));
        }
        let link_rows = query("SELECT state_at FROM links WHERE state_at IS NOT NULL")
            .fetch_all(&self.pool)
            .await
            .ctx("coord live links")?;
        for r in link_rows {
            if let Ok(k) = r.get::<String, _>(0).parse::<fg_model::ids::Key>() {
                let sp = fg_model::formats::blob_span(&k.0);
                if sp.pack.0 > 0 {
                    live.insert(crate::store::blob_pack_path(sp.pack.0));
                }
            }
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
        let owned = list_owned_prefixes(
            store,
            &["groups", "edges", "epacks", "masks", "stats", "blobs", "index", "runs", "deletions"],
        )
        .await?;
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
        let q = "SELECT seq, group_hash, del_seq, del_bitmap, del_ref, ext_meta, row_count FROM sources WHERE source_id=?1 ORDER BY seq ASC";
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
                let ext_meta: Option<String> = r.get(5);
                let is_ext_pq = ext_meta.as_deref().is_some_and(|e| e.contains("ext_parquet"));
                let row_count =
                    r.get::<Option<i64>, _>(6).map(|v| v.max(0) as u64).filter(|&n| n > 0 || is_ext_pq);
                Ok(crate::commit::SourceGroup {
                    seq: r.get::<i64, _>(0) as u64,
                    group: r.get::<String, _>(1).parse()?,
                    del_seq: r.get::<i64, _>(2) as u64,
                    del_bitmap,
                    ext_meta,
                    row_count,
                })
            })
            .collect()
    }

    pub async fn sync_ext_parquet_sources(
        &self,
        store: &Store,
        source_id: &str,
        upserts: Vec<(u64, fg_model::ids::Key, String, u64)>,
        retired_seqs: Vec<u64>,
        now_ms: i64,
    ) -> Result<()> {
        if upserts.is_empty() && retired_seqs.is_empty() {
            return Ok(());
        }
        let op = fg_model::edge::CommitOp::SyncExtSource {
            source_id: source_id.to_owned(),
            upserts,
            retired_seqs,
        };
        self.commit(store, vec![op], now_ms).await?;
        Ok(())
    }

    pub async fn supergroup_done(
        &self,
        sg: fg_model::ids::Key,
        f: fg_model::ids::Key,
        m: fg_model::ids::Key,
        ds: u64,
    ) -> Result<fg_model::edge::DoneBits> {
        Ok(self.supergroup_done_batch(&[(sg, f, m, ds)]).await?.into_iter().next().unwrap_or_default())
    }

    pub async fn supergroup_done_batch(
        &self,
        keys: &[(fg_model::ids::Key, fg_model::ids::Key, fg_model::ids::Key, u64)],
    ) -> Result<Vec<fg_model::edge::DoneBits>> {
        use fg_model::{Error, edge::DoneBits};
        let mut found: std::collections::BTreeMap<(String, String, String, u64), DoneBits> =
            Default::default();
        for chunk in keys.chunks(200) {
            let (ph, cols) = (vec!["(?,?,?,?)"; chunk.len()].join(","), "supergroup,edge_hash,mask,del_seq");
            let sql = format!("SELECT {cols},done_bits FROM supergroup_done WHERE ({cols}) IN (VALUES {ph})");
            let mut q = query(sqlx::AssertSqlSafe(sql));
            for &(sg, f, m, ds) in chunk {
                q = q.bind(sg.to_string()).bind(f.to_string()).bind(m.to_string()).bind(ds as i64);
            }
            for r in q.fetch_all(&self.pool).await.ctx("sg batch")? {
                let raw: Vec<u8> = r.get(4);
                let b = raw.try_into().map_err(|_| Error::Corrupt("done_bits != 32B".into()))?;
                found.insert((r.get(0), r.get(1), r.get(2), r.get::<i64, _>(3) as u64), DoneBits(b));
            }
        }
        let get = |&(s, f, m, d): &(fg_model::ids::Key, fg_model::ids::Key, fg_model::ids::Key, u64)| {
            found.get(&(s.to_string(), f.to_string(), m.to_string(), d)).copied().unwrap_or_default()
        };
        Ok(keys.iter().map(get).collect())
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

pub async fn register_ve_tables(
    ctx: &lance::deps::datafusion::prelude::SessionContext,
    store: &Store,
    cat: &StoreCatalog,
    ve: &std::collections::BTreeMap<String, fg_model::edge::VeTableDef>,
    want: Option<&std::collections::BTreeSet<String>>,
) -> Result<(Vec<String>, Vec<(String, String, String)>)> {
    let mut views: Vec<_> = ve
        .iter()
        .filter_map(|(n, vt)| vt.view_sql.as_ref().map(|s| (n.clone(), s.clone(), "{}".into())))
        .collect();
    let needed = want.map(|w| crate::sqltext::expand_views(w, &views));
    let wants = |n: &str| needed.as_ref().is_none_or(|s| s.contains(n) || s.contains(&n.to_lowercase()));
    let (mut names, mut materialized) = (Vec::new(), std::collections::BTreeSet::new());
    for (n, vt) in ve.iter().filter(|(n, _)| wants(n)) {
        let spec = match crate::schema::build_ve_table_spec(store, cat, vt).await? {
            Some(s) => Some(s),
            None if vt.source_id != *n => {
                let mut alt = vt.clone();
                alt.source_id = n.clone();
                crate::schema::build_ve_table_spec(store, cat, &alt).await?
            }
            None => None,
        };
        if let Some(spec) = spec {
            let p = std::sync::Arc::new(crate::sql::GroupTableProvider { store: store.clone(), spec });
            let _ = ctx.register_table(lance::deps::datafusion::common::TableReference::bare(n.as_str()), p);
            names.push(n.clone());
            materialized.insert(n.clone());
        }
    }
    views.retain(|(n, _, _)| wants(n) && !materialized.contains(n));
    Ok((names, views))
}

#[cfg(test)]
#[path = "tests/fleet.rs"]
mod tests;
