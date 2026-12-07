//! Durable global-seq `_commits/<seq:012>.cbor` log + O(Supergroups) Value-Edge catalog.

use crate::Ctx;
use crate::objstore::{Store, store_error};
use crate::ve_store as vs;
use bytes::Bytes;
use fg_logic::value_edge::{KeepMap, resolve_pack_redirect};
use fg_model::edge::*;
use fg_model::ids::Key;
use fg_model::{Error, Result};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, path::Path};
use sqlx::{Row, query, raw_sql, sqlite::*};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

const VE_SCHEMA: &str = include_str!("ve_schema.sql");
const COMMIT_MAGIC: &[u8; 4] = b"FGCB";
type RunSnap = (Option<Vec<u8>>, Option<String>, bool);

fn encode_commit(rec: &CommitRecord) -> Result<Vec<u8>> {
    Ok([COMMIT_MAGIC.as_slice(), &vs::zstd_pack(&serde_json::to_vec(rec).ctx("encode commit")?)?].concat())
}
fn decode_commit(bytes: &[u8]) -> Result<CommitRecord> {
    let raw = match bytes.strip_prefix(COMMIT_MAGIC) {
        Some(rest) => vs::zstd_unpack(rest)?,
        None => return serde_json::from_slice(bytes).ctx("decode commit"),
    };
    serde_json::from_slice(&raw).ctx("decode commit")
}
fn decode_u32_le(b: &[u8]) -> Vec<u32> {
    b.chunks_exact(4).map(|c| u32::from_le_bytes(c.try_into().unwrap())).collect()
}
fn merge_offsets(base: &mut Vec<u32>, add: &[u32]) {
    base.extend_from_slice(add);
    base.sort_unstable();
    base.dedup();
}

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
    async fn init(pool: SqlitePool) -> Result<Self> {
        raw_sql(VE_SCHEMA).execute(&pool).await.ctx("init ve schema")?;
        Ok(Self { pool })
    }
    pub async fn open(sqlite_path: &str) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{sqlite_path}"))
            .ctx("parse ve url")?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);
        Self::init(SqlitePoolOptions::new().max_connections(4).connect_with(opts).await.ctx("open ve")?).await
    }
    pub async fn open_memory() -> Result<Self> {
        Self::init(SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.ctx("ve")?)
            .await
    }
    async fn all(&self, sql: &'static str) -> Result<Vec<SqliteRow>> {
        query(sql).fetch_all(&self.pool).await.ctx("ve query")
    }
    async fn one(&self, sql: &'static str, k: &str) -> Result<Option<SqliteRow>> {
        query(sql).bind(k).fetch_optional(&self.pool).await.ctx("ve query")
    }
    async fn meta_u64(&self, key: &str) -> Result<u64> {
        Ok(self
            .one("SELECT val FROM ve_meta WHERE key=?1", key)
            .await?
            .map_or(0, |r| r.get::<i64, _>(0) as u64))
    }
    pub async fn last_commit_seq(&self) -> Result<u64> {
        self.meta_u64("last_commit_seq").await
    }
    pub async fn epoch(&self) -> Result<u64> {
        self.meta_u64("epoch").await
    }
    /// Validates CAS & non-tombstone guards, auto-spills large deletions, writes `_commits/<seq>.cbor`
    /// via `If-None-Match`, then applies ops atomically in one SQLite tx.
    pub async fn commit(&self, store: &Store, mut ops: Vec<CommitOp>, now_ms: i64) -> Result<CommitRecord> {
        self.validate_pre_commit(&ops).await?;
        self.maybe_spill_deletions(store, &mut ops).await?;
        let seq = self.last_commit_seq().await? + 1;
        let record = CommitRecord { seq, epoch: self.epoch().await?, timestamp_ms: now_ms, ops };
        let payload = PutPayload::from(Bytes::from(encode_commit(&record)?));
        let opts = PutOptions::from(PutMode::Create);
        store.inner.put_opts(&Path::from(commit_path(seq)), payload, opts).await.map_err(|e| match e {
            object_store::Error::AlreadyExists { .. } => Error::Conflict(format!("commit seq {seq} fenced")),
            other => store_error(other),
        })?;
        self.apply_record(&record).await?;
        Ok(record)
    }
    async fn maybe_spill_deletions(&self, store: &Store, ops: &mut [CommitOp]) -> Result<()> {
        let q = "SELECT del_bitmap, del_ref FROM ve_sources WHERE source_id=?1 AND seq=?2";
        for op in ops.iter_mut() {
            let CommitOp::DeleteRows { source_id, seq, added_offsets, spilled_hash, .. } = op else {
                continue;
            };
            if spilled_hash.is_some() {
                continue;
            }
            let r =
                query(q).bind(&*source_id).bind(*seq as i64).fetch_optional(&self.pool).await.ctx("del")?;
            let mut offs = match r.map(|r| (r.get::<Option<String>, _>(1), r.get::<Option<Vec<u8>>, _>(0))) {
                Some((Some(h), _)) => vs::read_spilled_deletion(store, h.parse()?).await?,
                Some((None, Some(b))) => decode_u32_le(&b),
                _ => Vec::new(),
            };
            merge_offsets(&mut offs, added_offsets);
            if offs.len() * 4 > INLINE_DEL_BITMAP_MAX {
                *spilled_hash = Some(vs::write_spilled_deletion(store, &offs).await?);
                added_offsets.clear();
            }
        }
        Ok(())
    }
    /// Replays `_commits/` after `last_commit_seq`, then writes `EpochFence` at `max_seq + 1`.
    pub async fn takeover_and_replay(&self, store: &Store, holder: &str, now_ms: i64) -> Result<u64> {
        let after = self.last_commit_seq().await?;
        let parse = |m: object_store::ObjectMeta| async move {
            let s = m.location.filename().and_then(|n| n.strip_suffix(".cbor")).and_then(|s| s.parse().ok());
            Ok(s.filter(|&seq| seq > after).map(|seq| (seq, m.location)))
        };
        let mut keys: Vec<(u64, Path)> = store
            .inner
            .list(Some(&Path::from("_commits")))
            .try_filter_map(parse)
            .try_collect()
            .await
            .map_err(store_error)?;
        keys.sort_by_key(|(seq, _)| *seq);
        for (_, path) in keys {
            let b = store.inner.get(&path).await.map_err(store_error)?.bytes().await.map_err(store_error)?;
            self.apply_record(&decode_commit(&b)?).await?;
        }
        let next_epoch = self.epoch().await? + 1;
        let fence = CommitOp::EpochFence { new_epoch: next_epoch, holder: holder.to_owned() };
        self.commit(store, vec![fence], now_ms).await?;
        Ok(next_epoch)
    }
    async fn ensure_live(&self, c: &str) -> Result<()> {
        if self.is_tombstoned(c).await? {
            return Err(Error::Conflict(format!("cannot reference tombstoned container {c}")));
        }
        Ok(())
    }
    async fn validate_pre_commit(&self, ops: &[CommitOp]) -> Result<()> {
        use CommitOp::*;
        let cas_q = "SELECT del_seq FROM ve_sources WHERE source_id=?1 AND seq=?2";
        for op in ops {
            match op {
                AppendSource { group, .. } => self.ensure_live(&group_path(*group)).await?,
                CompactSource { source_id, old_seqs, new_group, .. } => {
                    self.ensure_live(&group_path(*new_group)).await?;
                    for &(seq, exp) in old_seqs {
                        let r =
                            query(cas_q).bind(source_id).bind(seq as i64).fetch_optional(&self.pool).await;
                        let act = r.ctx("cas")?.map(|r| r.get::<i64, _>(0) as u64);
                        if act != Some(exp) {
                            let m = format!(
                                "compaction CAS mismatch on {source_id}[{seq}]: expected {exp}, got {act:?}"
                            );
                            return Err(Error::Conflict(m));
                        }
                    }
                }
                SetSupergroupEpack { epack_ref: r, .. }
                | RegisterKeyMapRun { run_ref: r, .. }
                | SetExternalPin { container_ref: r, .. } => self.ensure_live(r).await?,
                RecordRun { snapshot_inline, snapshot_path, .. } => {
                    if snapshot_inline.as_ref().is_some_and(|b| b.len() > INLINE_SNAPSHOT_MAX) {
                        return Err(Error::Invalid(format!("inline snapshot > {INLINE_SNAPSHOT_MAX}B")));
                    }
                    if let Some(p) = snapshot_path {
                        self.ensure_live(p).await?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    async fn apply_record(&self, rec: &CommitRecord) -> Result<()> {
        use CommitOp::*;
        let mut tx = self.pool.begin().await.ctx("begin ve tx")?;
        macro_rules! ex {
            ($sql:expr $(, $a:expr)*) => {{ query($sql)$(.bind($a))*.execute(&mut *tx).await.ctx("ve")?; }};
        }
        macro_rules! rep {
            ($t:literal, $v:literal $(, $a:expr)*) => {
                ex!(concat!("INSERT OR REPLACE INTO ", $t, " VALUES (", $v, ")"), $($a),*)
            };
        }
        let (src_ins, k) = ("INSERT INTO ve_sources VALUES (?1,?2,?3,0,NULL,NULL)", |x: &Key| x.to_string());
        for op in &rec.ops {
            match op {
                EpochFence { new_epoch: e, .. } => rep!("ve_meta", "'epoch',?1", *e as i64),
                AppendSource { source_id: s, seq, group: g } => ex!(src_ins, s, *seq as i64, k(g)),
                DeleteRows { source_id: s, seq, del_seq: d, added_offsets: add, spilled_hash: sp } => {
                    let (blob, spill) = match sp {
                        Some(h) => (None, Some(k(h))),
                        None => {
                            let q = "SELECT del_bitmap FROM ve_sources WHERE source_id=?1 AND seq=?2";
                            let r = query(q)
                                .bind(s)
                                .bind(*seq as i64)
                                .fetch_optional(&mut *tx)
                                .await
                                .ctx("rb")?;
                            let b = r.and_then(|r| r.get::<Option<Vec<u8>>, _>(0));
                            let mut offs = b.map(|b| decode_u32_le(&b)).unwrap_or_default();
                            merge_offsets(&mut offs, add);
                            (Some(offs.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<u8>>()), None)
                        }
                    };
                    let q = "UPDATE ve_sources SET del_seq=?1,del_bitmap=?2,del_ref=?3 WHERE source_id=?4 AND seq=?5";
                    ex!(q, *d as i64, blob, spill, s, *seq as i64)
                }
                CompactSource { source_id: s, old_seqs, new_seq, new_group: g } => {
                    for &(o, _) in old_seqs {
                        ex!("DELETE FROM ve_sources WHERE source_id=?1 AND seq=?2", s, o as i64)
                    }
                    ex!(src_ins, s, *new_seq as i64, k(g))
                }
                SetSupergroupDone { supergroup: sg, canon_fn: f, mask: m, del_seq: d, done_bits: b } => {
                    rep!("ve_supergroup_done", "?1,?2,?3,?4,?5", k(sg), k(f), k(m), *d as i64, b.0.as_slice())
                }
                SetSupergroupEpack { supergroup: sg, edge: e, epack_ref: r } => {
                    rep!("ve_supergroup_epacks", "?1,?2,?3", k(sg), k(e), r)
                }
                RegisterKeyMapRun { map_id: m, level: l, run_ref: r } => {
                    rep!("ve_key_map_runs", "?1,?2,?3", m, *l as i64, r)
                }
                DropKeyMapRuns { map_id: m, run_refs } => {
                    for r in run_refs {
                        ex!("DELETE FROM ve_key_map_runs WHERE map_id=?1 AND run_ref=?2", m, r)
                    }
                }
                SetPackRedirect { old_pack_id: o, new_pack_id: n } => {
                    rep!("ve_pack_redirect", "?1,?2", *o as i64, *n as i64)
                }
                SetFnKeep { new_fn: n, old_fn: o } => rep!("ve_fn_keep", "?1,?2", k(n), k(o)),
                SetFnIndexMode { canon_fn: f, mode } => {
                    rep!(
                        "ve_fn_index_mode",
                        "?1,?2",
                        k(f),
                        if matches!(mode, FnIndexMode::ValueIndexed) { "value" } else { "group" }
                    )
                }
                RecordRun { run_id: r, project: p, snapshot_inline: i, snapshot_path: sp, pinned } => {
                    rep!("ve_runs", "?1,?2,?3,?4,?5", r, p, i.as_deref(), sp.as_deref(), i64::from(*pinned))
                }
                SetExternalPin { owner_project: o, container_ref: c, held_by_project: h } => {
                    ex!("INSERT OR IGNORE INTO ve_external_pins VALUES (?1,?2,?3)", o, c, h)
                }
                ClearExternalPins { held_by_project: h } => {
                    ex!("DELETE FROM ve_external_pins WHERE held_by_project=?1", h)
                }
                Tombstone { container_ref: c, tombstoned_at_ms: t } => {
                    ex!("INSERT OR IGNORE INTO ve_tombstones VALUES (?1,?2)", c, *t)
                }
            }
        }
        rep!("ve_meta", "'last_commit_seq',?1", rec.seq as i64);
        tx.commit().await.ctx("commit ve tx")?;
        Ok(())
    }

    pub async fn supergroup_done(&self, sg: Key, f: Key, m: Key, ds: u64) -> Result<DoneBits> {
        Ok(self.supergroup_done_batch(&[(sg, f, m, ds)]).await?.into_iter().next().unwrap_or_default())
    }
    pub async fn supergroup_done_batch(&self, keys: &[(Key, Key, Key, u64)]) -> Result<Vec<DoneBits>> {
        let mut found: BTreeMap<(String, String, String, u64), DoneBits> = BTreeMap::new();
        for chunk in keys.chunks(200) {
            let ph = vec!["(?,?,?,?)"; chunk.len()].join(",");
            let sql = format!(
                "SELECT supergroup, canon_fn, mask, del_seq, done_bits FROM ve_supergroup_done \
                 WHERE (supergroup, canon_fn, mask, del_seq) IN (VALUES {ph})"
            );
            let mut q = query(sqlx::AssertSqlSafe(sql));
            for &(sg, f, m, ds) in chunk {
                q = q.bind(sg.to_string()).bind(f.to_string()).bind(m.to_string()).bind(ds as i64);
            }
            for r in q.fetch_all(&self.pool).await.ctx("sg batch")? {
                let b = r
                    .get::<Vec<u8>, _>(4)
                    .try_into()
                    .map_err(|_| Error::Corrupt("done_bits != 32B".into()))?;
                found.insert((r.get(0), r.get(1), r.get(2), r.get::<i64, _>(3) as u64), DoneBits(b));
            }
        }
        let get = |&(sg, f, m, ds): &(Key, Key, Key, u64)| {
            found.get(&(sg.to_string(), f.to_string(), m.to_string(), ds)).copied().unwrap_or_default()
        };
        Ok(keys.iter().map(get).collect())
    }
    pub async fn all_live_containers(&self) -> Result<BTreeSet<String>> {
        let mut live = BTreeSet::new();
        for r in self.all("SELECT group_hash, del_ref FROM ve_sources").await? {
            live.insert(group_path(r.get::<String, _>(0).parse()?));
            if let Some(h) = r.get::<Option<String>, _>(1) {
                live.insert(deletion_path(h.parse()?));
            }
        }
        let u = "SELECT epack_ref FROM ve_supergroup_epacks UNION ALL SELECT run_ref FROM ve_key_map_runs \
                 UNION ALL SELECT snapshot_path FROM ve_runs WHERE snapshot_path IS NOT NULL \
                 UNION ALL SELECT container_ref FROM ve_external_pins";
        live.extend(self.all(u).await?.into_iter().map(|r| r.get::<String, _>(0)));
        let redir = self.pack_redirects().await?;
        if !redir.is_empty() {
            let ex: Vec<_> = live
                .iter()
                .filter_map(|c| vs::parse_blob_pack_id(c))
                .map(|id| vs::blob_pack_path(resolve_pack_redirect(id, &redir)))
                .collect();
            live.extend(ex);
        }
        Ok(live)
    }
    pub async fn source_groups(&self, source_id: &str) -> Result<Vec<SourceGroup>> {
        let q = "SELECT seq, group_hash, del_seq, del_bitmap, del_ref FROM ve_sources WHERE source_id=?1 ORDER BY seq ASC";
        let rows = query(q).bind(source_id).fetch_all(&self.pool).await.ctx("src")?;
        rows.into_iter()
            .map(|r| {
                let del_bitmap = match (r.get::<Option<String>, _>(4), r.get::<Option<Vec<u8>>, _>(3)) {
                    (Some(h), _) => DelBitmap::Spilled { hash: h.parse()?, count: 0 },
                    (None, Some(b)) => DelBitmap::from_offsets(decode_u32_le(&b)),
                    _ => DelBitmap::Empty,
                };
                Ok(SourceGroup {
                    seq: r.get::<i64, _>(0) as u64,
                    group: r.get::<String, _>(1).parse()?,
                    del_seq: r.get::<i64, _>(2) as u64,
                    del_bitmap,
                })
            })
            .collect()
    }
    pub async fn keep_map(&self) -> Result<KeepMap> {
        let mut map = KeepMap::default();
        for r in self.all("SELECT new_fn, old_fn FROM ve_fn_keep").await? {
            map.insert(r.get::<String, _>(0).parse()?, r.get::<String, _>(1).parse()?);
        }
        Ok(map)
    }
    pub async fn tombstones(&self) -> Result<BTreeMap<String, i64>> {
        let rs = self.all("SELECT container_ref, tombstoned_at FROM ve_tombstones").await?;
        Ok(rs.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }
    pub async fn is_tombstoned(&self, c: &str) -> Result<bool> {
        Ok(self.one("SELECT 1 FROM ve_tombstones WHERE container_ref=?1", c).await?.is_some())
    }
    pub async fn key_map_runs(&self, map_id: &str) -> Result<Vec<(u8, String)>> {
        let q = "SELECT level, run_ref FROM ve_key_map_runs WHERE map_id=?1 ORDER BY level, run_ref";
        let rs = query(q).bind(map_id).fetch_all(&self.pool).await.ctx("km")?;
        Ok(rs.into_iter().map(|r| (r.get::<i64, _>(0) as u8, r.get(1))).collect())
    }
    pub async fn pack_redirects(&self) -> Result<BTreeMap<u64, u64>> {
        let rs = self.all("SELECT old_pack_id, new_pack_id FROM ve_pack_redirect").await?;
        Ok(rs.into_iter().map(|r| (r.get::<i64, _>(0) as u64, r.get::<i64, _>(1) as u64)).collect())
    }
    pub async fn external_pins(&self) -> Result<BTreeSet<String>> {
        let rs = self.all("SELECT container_ref FROM ve_external_pins").await?;
        Ok(rs.into_iter().map(|r| r.get(0)).collect())
    }
    pub async fn fn_index_mode(&self, f: Key) -> Result<Option<FnIndexMode>> {
        let r = self.one("SELECT mode FROM ve_fn_index_mode WHERE canon_fn=?1", &f.to_string()).await?;
        Ok(r.map(|r| {
            if r.get::<String, _>(0) == "value" { FnIndexMode::ValueIndexed } else { FnIndexMode::GroupOnly }
        }))
    }
    pub async fn run_snapshot(&self, run_id: &str) -> Result<Option<RunSnap>> {
        let q = "SELECT snapshot_inline, snapshot_path, pinned FROM ve_runs WHERE run_id=?1";
        Ok(self.one(q, run_id).await?.map(|r| (r.get(0), r.get(1), r.get::<i64, _>(2) != 0)))
    }
}

#[cfg(test)]
#[path = "tests/ve_commit.rs"]
mod tests;
