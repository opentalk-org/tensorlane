//! Durable global-seq `_commits/<seq:012>.cbor` log + O(Supergroups) Value-Edge catalog.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use bytes::Bytes;
use fg_logic::value_edge::KeepMap;
use fg_model::edge::{
    CommitOp, CommitRecord, DelBitmap, DoneBits, FnIndexMode, INLINE_SNAPSHOT_MAX, commit_path,
};
use fg_model::ids::Key;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{Row, query, raw_sql};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

const VE_SCHEMA: &str = include_str!("ve_schema.sql");

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceGroup {
    pub seq: u64,
    pub group: Key,
    pub del_seq: u64,
    pub del_bitmap: DelBitmap,
}

#[derive(Clone)]
pub struct VeCatalog {
    pool: SqlitePool,
}

impl VeCatalog {
    pub async fn open(sqlite_path: &str) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{sqlite_path}"))
            .ctx("parse ve catalog url")?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);
        let pool =
            SqlitePoolOptions::new().max_connections(4).connect_with(opts).await.ctx("open ve sqlite")?;
        raw_sql(VE_SCHEMA).execute(&pool).await.ctx("init ve schema")?;
        Ok(Self { pool })
    }

    pub async fn open_memory() -> Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .ctx("open ve memory sqlite")?;
        raw_sql(VE_SCHEMA).execute(&pool).await.ctx("init ve schema")?;
        Ok(Self { pool })
    }

    async fn meta_u64(&self, key: &str) -> Result<u64> {
        let row = query("SELECT val FROM ve_meta WHERE key = ?1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .ctx("read ve_meta")?;
        Ok(row.map(|r| r.get::<i64, _>(0) as u64).unwrap_or(0))
    }

    pub async fn last_commit_seq(&self) -> Result<u64> {
        self.meta_u64("last_commit_seq").await
    }

    pub async fn epoch(&self) -> Result<u64> {
        self.meta_u64("epoch").await
    }

    /// Commits a round: validates CAS guards, writes `_commits/<seq:012>.cbor` via `If-None-Match`
    /// (`PutMode::Create`), then applies all ops atomically in one SQLite transaction.
    pub async fn commit(&self, store: &Store, ops: Vec<CommitOp>, now_ms: i64) -> Result<CommitRecord> {
        self.validate_pre_commit(&ops).await?;
        let seq = self.last_commit_seq().await? + 1;
        let epoch = self.epoch().await?;
        let record = CommitRecord { seq, epoch, timestamp_ms: now_ms, ops };
        let payload = serde_json::to_vec(&record).ctx("encode commit record")?;
        let path = Path::from(commit_path(seq));
        store
            .inner
            .put_opts(&path, PutPayload::from(Bytes::from(payload)), PutOptions::from(PutMode::Create))
            .await
            .map_err(|e| match e {
                object_store::Error::AlreadyExists { .. } => {
                    Error::Conflict(format!("commit seq {seq} fenced by another coordinator"))
                }
                other => store_error(other),
            })?;
        self.apply_record(&record).await?;
        Ok(record)
    }

    /// Crash recovery & coordinator takeover: replays all `_commits/` after `last_commit_seq`,
    /// then writes `EpochFence` at `max_seq + 1` via `If-None-Match` before serving.
    pub async fn takeover_and_replay(&self, store: &Store, holder: &str, now_ms: i64) -> Result<u64> {
        let after = self.last_commit_seq().await?;
        let prefix = Path::from("_commits");
        let mut keys: Vec<(u64, Path)> = store
            .inner
            .list(Some(&prefix))
            .try_filter_map(|meta| async move {
                let parsed = meta
                    .location
                    .filename()
                    .and_then(|n| n.strip_suffix(".cbor"))
                    .and_then(|s| s.parse::<u64>().ok())
                    .filter(|&seq| seq > after)
                    .map(|seq| (seq, meta.location));
                Ok(parsed)
            })
            .try_collect()
            .await
            .map_err(store_error)?;
        keys.sort_by_key(|(seq, _)| *seq);
        for (_, path) in keys {
            let bytes =
                store.inner.get(&path).await.map_err(store_error)?.bytes().await.map_err(store_error)?;
            let rec: CommitRecord = serde_json::from_slice(&bytes).ctx("decode commit record")?;
            self.apply_record(&rec).await?;
        }
        let next_epoch = self.epoch().await? + 1;
        let fence = CommitOp::EpochFence { new_epoch: next_epoch, holder: holder.to_owned() };
        self.commit(store, vec![fence], now_ms).await?;
        Ok(next_epoch)
    }

    async fn validate_pre_commit(&self, ops: &[CommitOp]) -> Result<()> {
        for op in ops {
            match op {
                CommitOp::CompactSource { source_id, old_seqs, .. } => {
                    for &(seq, expected_del_seq) in old_seqs {
                        let row = query("SELECT del_seq FROM ve_sources WHERE source_id = ?1 AND seq = ?2")
                            .bind(source_id)
                            .bind(seq as i64)
                            .fetch_optional(&self.pool)
                            .await
                            .ctx("check compaction CAS")?;
                        let actual = row.map(|r| r.get::<i64, _>(0) as u64);
                        if actual != Some(expected_del_seq) {
                            return Err(Error::Conflict(format!(
                                "compaction CAS mismatch on {source_id}[{seq}]: expected del_seq {expected_del_seq}, got {actual:?}"
                            )));
                        }
                    }
                }
                CommitOp::SetExternalPin { container_ref, .. } => {
                    if self.is_tombstoned(container_ref).await? {
                        return Err(Error::Conflict(format!(
                            "cannot pin tombstoned container {container_ref}"
                        )));
                    }
                }
                CommitOp::RecordRun { snapshot_inline: Some(b), .. } if b.len() > INLINE_SNAPSHOT_MAX => {
                    return Err(Error::Invalid(format!(
                        "inline run snapshot {}B exceeds {INLINE_SNAPSHOT_MAX}B",
                        b.len()
                    )));
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn apply_record(&self, rec: &CommitRecord) -> Result<()> {
        let mut tx = self.pool.begin().await.ctx("begin ve tx")?;
        macro_rules! ex {
            ($sql:expr $(, $a:expr)*) => { query($sql)$(.bind($a))*.execute(&mut *tx).await.ctx("ve")? };
        }
        for op in &rec.ops {
            match op {
                CommitOp::EpochFence { new_epoch: e, .. } => {
                    ex!("INSERT OR REPLACE INTO ve_meta VALUES ('epoch',?1)", *e as i64);
                }
                CommitOp::AppendSource { source_id: s, seq, group: g } => {
                    let q = "INSERT INTO ve_sources VALUES (?1,?2,?3,0,NULL,NULL)";
                    ex!(q, s, *seq as i64, g.to_string());
                }
                CommitOp::DeleteRows {
                    source_id: s,
                    seq,
                    del_seq: d,
                    added_offsets: add,
                    spilled_hash: sp,
                } => {
                    let q = "SELECT del_bitmap FROM ve_sources WHERE source_id=?1 AND seq=?2";
                    let row = query(q).bind(s).bind(*seq as i64).fetch_optional(&mut *tx).await.ctx("rb")?;
                    let mut offs: Vec<u32> = row
                        .and_then(|r| r.get::<Option<Vec<u8>>, _>(0))
                        .map(|b| {
                            b.chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect()
                        })
                        .unwrap_or_default();
                    offs.extend_from_slice(add);
                    offs.sort_unstable();
                    offs.dedup();
                    let (blob, spill) = match sp {
                        Some(h) => (None, Some(h.to_string())),
                        None => (Some(offs.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>()), None),
                    };
                    let u = "UPDATE ve_sources SET del_seq=?1,del_bitmap=?2,del_ref=?3 WHERE source_id=?4 AND seq=?5";
                    ex!(u, *d as i64, blob, spill, s, *seq as i64);
                }
                CommitOp::CompactSource { source_id: s, old_seqs, new_seq, new_group: g } => {
                    for &(o, _) in old_seqs {
                        ex!("DELETE FROM ve_sources WHERE source_id=?1 AND seq=?2", s, o as i64);
                    }
                    let q = "INSERT INTO ve_sources VALUES (?1,?2,?3,0,NULL,NULL)";
                    ex!(q, s, *new_seq as i64, g.to_string());
                }
                CommitOp::SetSupergroupDone {
                    supergroup: sg,
                    canon_fn: f,
                    mask: m,
                    del_seq: d,
                    done_bits: b,
                } => {
                    let q = "INSERT OR REPLACE INTO ve_supergroup_done VALUES (?1,?2,?3,?4,?5)";
                    ex!(q, sg.to_string(), f.to_string(), m.to_string(), *d as i64, b.0.as_slice());
                }
                CommitOp::SetSupergroupEpack { supergroup: sg, edge: e, epack_ref: r } => {
                    ex!(
                        "INSERT OR REPLACE INTO ve_supergroup_epacks VALUES (?1,?2,?3)",
                        sg.to_string(),
                        e.to_string(),
                        r
                    );
                }
                CommitOp::RegisterKeyMapRun { map_id: m, level: l, run_ref: r } => {
                    ex!("INSERT OR REPLACE INTO ve_key_map_runs VALUES (?1,?2,?3)", m, *l as i64, r);
                }
                CommitOp::DropKeyMapRuns { map_id: m, run_refs } => {
                    for r in run_refs {
                        ex!("DELETE FROM ve_key_map_runs WHERE map_id=?1 AND run_ref=?2", m, r);
                    }
                }
                CommitOp::SetPackRedirect { old_pack_id: o, new_pack_id: n } => {
                    ex!("INSERT OR REPLACE INTO ve_pack_redirect VALUES (?1,?2)", *o as i64, *n as i64);
                }
                CommitOp::SetFnKeep { new_fn: n, old_fn: o } => {
                    ex!("INSERT OR REPLACE INTO ve_fn_keep VALUES (?1,?2)", n.to_string(), o.to_string());
                }
                CommitOp::SetFnIndexMode { canon_fn: f, mode } => {
                    let s = if matches!(mode, FnIndexMode::ValueIndexed) { "value" } else { "group" };
                    ex!("INSERT OR REPLACE INTO ve_fn_index_mode VALUES (?1,?2)", f.to_string(), s);
                }
                CommitOp::RecordRun {
                    run_id: r,
                    project: p,
                    snapshot_inline: i,
                    snapshot_path: sp,
                    pinned,
                } => {
                    ex!(
                        "INSERT OR REPLACE INTO ve_runs VALUES (?1,?2,?3,?4,?5)",
                        r,
                        p,
                        i.as_deref(),
                        sp.as_deref(),
                        i64::from(*pinned)
                    );
                }
                CommitOp::SetExternalPin { owner_project: o, container_ref: c, held_by_project: h } => {
                    ex!("INSERT OR IGNORE INTO ve_external_pins VALUES (?1,?2,?3)", o, c, h);
                }
                CommitOp::ClearExternalPins { held_by_project: h } => {
                    ex!("DELETE FROM ve_external_pins WHERE held_by_project=?1", h);
                }
                CommitOp::Tombstone { container_ref: c, tombstoned_at_ms: t } => {
                    ex!("INSERT OR IGNORE INTO ve_tombstones VALUES (?1,?2)", c, *t);
                }
            }
        }
        ex!("INSERT OR REPLACE INTO ve_meta VALUES ('last_commit_seq',?1)", rec.seq as i64);
        tx.commit().await.ctx("commit ve tx")?;
        Ok(())
    }

    pub async fn supergroup_done(&self, sg: Key, f: Key, m: Key, ds: u64) -> Result<DoneBits> {
        let q = "SELECT done_bits FROM ve_supergroup_done WHERE supergroup=?1 AND canon_fn=?2 AND mask=?3 AND del_seq=?4";
        let Some(row) = query(q)
            .bind(sg.to_string())
            .bind(f.to_string())
            .bind(m.to_string())
            .bind(ds as i64)
            .fetch_optional(&self.pool)
            .await
            .ctx("sg")?
        else {
            return Ok(DoneBits::default());
        };
        let arr: [u8; 32] =
            row.get::<Vec<u8>, _>(0).try_into().map_err(|_| Error::Corrupt("done_bits != 32B".into()))?;
        Ok(DoneBits(arr))
    }

    pub async fn source_groups(&self, source_id: &str) -> Result<Vec<SourceGroup>> {
        let rows = query("SELECT seq, group_hash, del_seq, del_bitmap, del_ref FROM ve_sources WHERE source_id = ?1 ORDER BY seq ASC")
            .bind(source_id)
            .fetch_all(&self.pool)
            .await
            .ctx("list source groups")?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let group: Key = r.get::<String, _>(1).parse()?;
            let del_bitmap = if let Some(h) = r.get::<Option<String>, _>(4) {
                DelBitmap::Spilled { hash: h.parse()?, count: 0 }
            } else if let Some(b) = r.get::<Option<Vec<u8>>, _>(3) {
                let offs = b.chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect();
                DelBitmap::from_offsets(offs)
            } else {
                DelBitmap::Empty
            };
            out.push(SourceGroup {
                seq: r.get::<i64, _>(0) as u64,
                group,
                del_seq: r.get::<i64, _>(2) as u64,
                del_bitmap,
            });
        }
        Ok(out)
    }

    pub async fn keep_map(&self) -> Result<KeepMap> {
        let rows = query("SELECT new_fn, old_fn FROM ve_fn_keep").fetch_all(&self.pool).await.ctx("fk")?;
        let mut map = KeepMap::default();
        for r in rows {
            map.insert(r.get::<String, _>(0).parse()?, r.get::<String, _>(1).parse()?);
        }
        Ok(map)
    }

    pub async fn tombstones(&self) -> Result<BTreeMap<String, i64>> {
        let rows = query("SELECT container_ref, tombstoned_at FROM ve_tombstones")
            .fetch_all(&self.pool)
            .await
            .ctx("tb")?;
        Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    pub async fn is_tombstoned(&self, c: &str) -> Result<bool> {
        Ok(query("SELECT 1 FROM ve_tombstones WHERE container_ref=?1")
            .bind(c)
            .fetch_optional(&self.pool)
            .await
            .ctx("tb")?
            .is_some())
    }

    pub async fn key_map_runs(&self, map_id: &str) -> Result<Vec<(u8, String)>> {
        let q = "SELECT level, run_ref FROM ve_key_map_runs WHERE map_id=?1 ORDER BY level, run_ref";
        let rows = query(q).bind(map_id).fetch_all(&self.pool).await.ctx("km")?;
        Ok(rows.into_iter().map(|r| (r.get::<i64, _>(0) as u8, r.get(1))).collect())
    }

    pub async fn pack_redirects(&self) -> Result<BTreeMap<u64, u64>> {
        let rows = query("SELECT old_pack_id, new_pack_id FROM ve_pack_redirect")
            .fetch_all(&self.pool)
            .await
            .ctx("pr")?;
        Ok(rows.into_iter().map(|r| (r.get::<i64, _>(0) as u64, r.get::<i64, _>(1) as u64)).collect())
    }

    pub async fn external_pins(&self) -> Result<BTreeSet<String>> {
        let rows =
            query("SELECT container_ref FROM ve_external_pins").fetch_all(&self.pool).await.ctx("ep")?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    pub async fn fn_index_mode(&self, f: Key) -> Result<Option<FnIndexMode>> {
        let row = query("SELECT mode FROM ve_fn_index_mode WHERE canon_fn=?1")
            .bind(f.to_string())
            .fetch_optional(&self.pool)
            .await
            .ctx("fm")?;
        Ok(row.map(|r| {
            if r.get::<String, _>(0) == "value" { FnIndexMode::ValueIndexed } else { FnIndexMode::GroupOnly }
        }))
    }

    pub async fn run_snapshot(
        &self,
        run_id: &str,
    ) -> Result<Option<(Option<Vec<u8>>, Option<String>, bool)>> {
        let q = "SELECT snapshot_inline, snapshot_path, pinned FROM ve_runs WHERE run_id=?1";
        let row = query(q).bind(run_id).fetch_optional(&self.pool).await.ctx("rr")?;
        Ok(row.map(|r| (r.get(0), r.get(1), r.get::<i64, _>(2) != 0)))
    }
}

#[cfg(test)]
#[path = "tests/ve_commit.rs"]
mod tests;
