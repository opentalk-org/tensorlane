//! Coordinator control-plane persistence on `StoreCatalog` (`ve_jobs`, `ve_tokens`, `ve_secrets`,
//! `ve_stores`, `ve_chains`, `ve_links`, `ve_views`, `ve_tags`, `ve_values`) and 60s SQLite
//! snapshot/restore (`_catalog/snapshot.sqlite.zst`).

use crate::Ctx;
use crate::auth::random_hex;
use crate::commit::StoreCatalog;
use crate::compact::truncate_commits_before;
use crate::objstore::{Store, store_error};
use crate::store::{zstd_pack, zstd_unpack};
use bytes::Bytes;
use fg_model::Result;
use fg_model::fleet::Token;
use object_store::{ObjectStoreExt, path::Path as ObjPath};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, Row, query, query_as};
use std::path::Path;

pub const SNAPSHOT_PATH: &str = "_catalog/snapshot.sqlite.zst";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct JobRow {
    pub id: String,
    pub state: String,
    pub project: String,
    pub meta_json: String,
    pub started_us: i64,
    pub finished_us: Option<i64>,
    pub pinned: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct ChainRow {
    pub call_key: String,
    pub op_key: String,
    pub kind: String,
    pub status: String,
    #[sqlx(try_from = "i64")]
    pub links: u64,
    pub seed: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct LinkRow {
    pub call_key: String,
    #[sqlx(try_from = "i64")]
    pub k: u64,
    pub link_key: String,
    pub prev_state: String,
    pub state: Option<String>,
    pub input_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct ViewRow {
    pub name: String,
    pub sql: String,
    pub params: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, FromRow)]
pub struct ValueRow {
    pub name: String,
    pub op_key: String,
    pub call_key: String,
    pub payload: Vec<u8>,
}

impl StoreCatalog {
    async fn del_one(&self, sql: &'static str, key: &str, what: &str) -> Result<bool> {
        let r = query(sql).bind(key).execute(&self.pool).await.ctx(what)?;
        Ok(r.rows_affected() > 0)
    }

    // -- Jobs ----------------------------------------------------------------

    pub async fn save_job(&self, job: &JobRow) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO ve_jobs VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";
        query(sql)
            .bind(&job.id)
            .bind(&job.state)
            .bind(&job.project)
            .bind(&job.meta_json)
            .bind(job.started_us)
            .bind(job.finished_us)
            .bind(i64::from(job.pinned))
            .execute(&self.pool)
            .await
            .ctx("save_job")?;
        Ok(())
    }

    pub async fn get_job(&self, id: &str) -> Result<Option<JobRow>> {
        query_as::<_, JobRow>("SELECT * FROM ve_jobs WHERE id = ?1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .ctx("get_job")
    }

    pub async fn list_jobs(&self, project: Option<&str>, limit: usize) -> Result<Vec<JobRow>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let q = match project {
            Some(proj) => query_as::<_, JobRow>(
                "SELECT * FROM ve_jobs WHERE project = ?1 ORDER BY started_us DESC, id DESC LIMIT ?2",
            )
            .bind(proj)
            .bind(limit),
            None => query_as::<_, JobRow>("SELECT * FROM ve_jobs ORDER BY started_us DESC, id DESC LIMIT ?1")
                .bind(limit),
        };
        q.fetch_all(&self.pool).await.ctx("list_jobs")
    }

    pub async fn pin_job(&self, id: &str, pinned: bool) -> Result<bool> {
        let r = query("UPDATE ve_jobs SET pinned = ?1 WHERE id = ?2")
            .bind(i64::from(pinned))
            .bind(id)
            .execute(&self.pool)
            .await
            .ctx("pin_job")?;
        Ok(r.rows_affected() > 0)
    }

    pub async fn fail_unfinished_jobs(&self, finished_us: i64) -> Result<u64> {
        let sql = "UPDATE ve_jobs SET state = 'failed', finished_us = ?1 \
                   WHERE state IN ('queued', 'running')";
        let r = query(sql).bind(finished_us).execute(&self.pool).await.ctx("fail_unfinished_jobs")?;
        Ok(r.rows_affected())
    }

    // -- Tokens --------------------------------------------------------------

    pub async fn save_token(&self, token: &Token) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO ve_tokens \
                   (id, kind, org, hosts, policy, secret_hash, created_us, revoked_us) \
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)";
        query(sql)
            .bind(&token.id)
            .bind(&token.kind)
            .bind(&token.org)
            .bind(&token.hosts)
            .bind(&token.policy)
            .bind(&token.secret_hash)
            .bind(token.created.0)
            .bind(token.revoked.map(|t| t.0))
            .execute(&self.pool)
            .await
            .ctx("save_token")?;
        Ok(())
    }

    pub async fn revoke_token(&self, id: &str, revoked_us: i64) -> Result<bool> {
        let sql = "UPDATE ve_tokens SET revoked_us = ?1 WHERE id = ?2 AND revoked_us IS NULL";
        let r = query(sql).bind(revoked_us).bind(id).execute(&self.pool).await.ctx("revoke_token")?;
        Ok(r.rows_affected() > 0)
    }

    pub async fn get_token(&self, id: &str) -> Result<Option<Token>> {
        let sql = "SELECT id, kind, org, hosts, policy, secret_hash, created_us AS created, \
                   revoked_us AS revoked FROM ve_tokens WHERE id = ?1";
        query_as::<_, Token>(sql).bind(id).fetch_optional(&self.pool).await.ctx("get_token")
    }

    pub async fn list_tokens(&self) -> Result<Vec<Token>> {
        let sql = "SELECT id, kind, org, hosts, policy, secret_hash, created_us AS created, \
                   revoked_us AS revoked FROM ve_tokens ORDER BY created_us ASC, id ASC";
        query_as::<_, Token>(sql).fetch_all(&self.pool).await.ctx("list_tokens")
    }

    // -- Secrets & Stores ----------------------------------------------------

    pub async fn set_secret(&self, name: &str, sealed: &[u8]) -> Result<()> {
        query("INSERT OR REPLACE INTO ve_secrets (name, sealed) VALUES (?1, ?2)")
            .bind(name)
            .bind(sealed)
            .execute(&self.pool)
            .await
            .ctx("set_secret")?;
        Ok(())
    }

    pub async fn rm_secret(&self, name: &str) -> Result<bool> {
        self.del_one("DELETE FROM ve_secrets WHERE name = ?1", name, "rm_secret").await
    }

    pub async fn list_secrets(&self) -> Result<Vec<(String, Vec<u8>)>> {
        let rows = query("SELECT name, sealed FROM ve_secrets ORDER BY name ASC")
            .fetch_all(&self.pool)
            .await
            .ctx("list_secrets")?;
        Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    pub async fn set_store(&self, target: &str, config_json: &str) -> Result<()> {
        query("INSERT OR REPLACE INTO ve_stores (target, config_json) VALUES (?1, ?2)")
            .bind(target)
            .bind(config_json)
            .execute(&self.pool)
            .await
            .ctx("set_store")?;
        Ok(())
    }

    pub async fn rm_store(&self, target: &str) -> Result<bool> {
        self.del_one("DELETE FROM ve_stores WHERE target = ?1", target, "rm_store").await
    }

    pub async fn list_stores(&self) -> Result<Vec<(String, String)>> {
        let rows = query("SELECT target, config_json FROM ve_stores ORDER BY target ASC")
            .fetch_all(&self.pool)
            .await
            .ctx("list_stores")?;
        Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    // -- Chains & Links ------------------------------------------------------

    pub async fn save_chain(&self, chain: &ChainRow) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO ve_chains \
                   (call_key, op_key, kind, status, links, seed) VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
        query(sql)
            .bind(&chain.call_key)
            .bind(&chain.op_key)
            .bind(&chain.kind)
            .bind(&chain.status)
            .bind(chain.links as i64)
            .bind(chain.seed)
            .execute(&self.pool)
            .await
            .ctx("save_chain")?;
        Ok(())
    }

    pub async fn load_chain(&self, call_key: &str) -> Result<Option<ChainRow>> {
        let sql = "SELECT call_key, op_key, kind, status, links, seed FROM ve_chains WHERE call_key = ?1";
        query_as::<_, ChainRow>(sql).bind(call_key).fetch_optional(&self.pool).await.ctx("load_chain")
    }

    pub async fn save_link(&self, link: &LinkRow) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO ve_links \
                   (call_key, k, link_key, prev_state, state, input_digest) \
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6)";
        query(sql)
            .bind(&link.call_key)
            .bind(link.k as i64)
            .bind(&link.link_key)
            .bind(&link.prev_state)
            .bind(&link.state)
            .bind(&link.input_digest)
            .execute(&self.pool)
            .await
            .ctx("save_link")?;
        Ok(())
    }

    pub async fn load_links(&self, call_key: &str) -> Result<Vec<LinkRow>> {
        let sql = "SELECT call_key, k, link_key, prev_state, state, input_digest \
                   FROM ve_links WHERE call_key = ?1 ORDER BY k ASC";
        query_as::<_, LinkRow>(sql).bind(call_key).fetch_all(&self.pool).await.ctx("load_links")
    }

    // -- Views, Tags, Values -------------------------------------------------

    pub async fn save_view(&self, view: &ViewRow) -> Result<()> {
        query("INSERT OR REPLACE INTO ve_views (name, sql, params) VALUES (?1, ?2, ?3)")
            .bind(&view.name)
            .bind(&view.sql)
            .bind(&view.params)
            .execute(&self.pool)
            .await
            .ctx("save_view")?;
        Ok(())
    }

    pub async fn drop_view(&self, name: &str) -> Result<bool> {
        self.del_one("DELETE FROM ve_views WHERE name = ?1", name, "drop_view").await
    }

    pub async fn list_views(&self) -> Result<Vec<ViewRow>> {
        query_as::<_, ViewRow>("SELECT name, sql, params FROM ve_views ORDER BY name ASC")
            .fetch_all(&self.pool)
            .await
            .ctx("list_views")
    }

    pub async fn set_tag(&self, tag: &str, job_id: &str) -> Result<()> {
        query("INSERT OR REPLACE INTO ve_tags (tag, job_id) VALUES (?1, ?2)")
            .bind(tag)
            .bind(job_id)
            .execute(&self.pool)
            .await
            .ctx("set_tag")?;
        Ok(())
    }

    pub async fn tag_job(&self, tag: &str) -> Result<Option<String>> {
        let row = query("SELECT job_id FROM ve_tags WHERE tag = ?1")
            .bind(tag)
            .fetch_optional(&self.pool)
            .await
            .ctx("tag_job")?;
        Ok(row.map(|r| r.get(0)))
    }

    pub async fn set_value(&self, val: &ValueRow) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO ve_values (name, op_key, call_key, payload) \
                   VALUES (?1, ?2, ?3, ?4)";
        query(sql)
            .bind(&val.name)
            .bind(&val.op_key)
            .bind(&val.call_key)
            .bind(&val.payload)
            .execute(&self.pool)
            .await
            .ctx("set_value")?;
        Ok(())
    }

    pub async fn get_value(&self, name: &str) -> Result<Option<ValueRow>> {
        let sql = "SELECT name, op_key, call_key, payload FROM ve_values WHERE name = ?1";
        query_as::<_, ValueRow>(sql).bind(name).fetch_optional(&self.pool).await.ctx("get_value")
    }

    // -- SQLite Snapshot & Restore -------------------------------------------

    /// Snapshots SQLite via `VACUUM INTO`, Zstd-compresses to `_catalog/snapshot.sqlite.zst`,
    /// and truncates `_commits/` strictly before `last_commit_seq`.
    pub async fn snapshot_sqlite(&self, store: &Store) -> Result<u64> {
        let tmp =
            std::env::temp_dir().join(format!("fg-ve-snap-{}-{}.sqlite", std::process::id(), random_hex(8)));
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
        let packed = zstd_pack(&raw.ctx("read snapshot")?)?;
        store.put(&ObjPath::from(SNAPSHOT_PATH), Bytes::from(packed)).await?;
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
        let q = "INSERT OR REPLACE INTO ve_leases VALUES (?1,?2,?3)";
        query(q).bind(id).bind(s).bind(e).execute(&self.pool).await.ctx("lease").map(|_| ())
    }

    pub async fn release_lease(&self, id: &str) -> Result<()> {
        let q = "DELETE FROM ve_leases WHERE lease_id=?1";
        query(q).bind(id).execute(&self.pool).await.ctx("lease").map(|_| ())
    }

    pub async fn min_active_lease_start_ms(&self, now: i64) -> Result<Option<i64>> {
        let q = "SELECT MIN(started_ms) FROM ve_leases WHERE expires_ms>?1";
        Ok(query(q).bind(now).fetch_one(&self.pool).await.ctx("lease")?.get(0))
    }

    pub async fn acquire_store_lock(&self, h: &str, ep: u64, now: i64, ttl: i64) -> Result<bool> {
        let q = "INSERT INTO ve_store_lock VALUES (1,?1,?2,?3) ON CONFLICT(id) DO UPDATE \
                 SET holder=excluded.holder,epoch=excluded.epoch,expires_ms=excluded.expires_ms \
                 WHERE (holder=excluded.holder AND excluded.epoch>=epoch) OR expires_ms<=?4 OR excluded.epoch>epoch";
        let exp = now.saturating_add(ttl);
        let r = query(q).bind(h).bind(ep as i64).bind(exp).bind(now).execute(&self.pool).await;
        Ok(r.ctx("store lock")?.rows_affected() > 0)
    }
}

#[cfg(test)]
#[path = "tests/fleet.rs"]
mod tests;
