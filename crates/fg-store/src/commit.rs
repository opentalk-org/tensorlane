//! Durable global-seq `_commits/<seq:012>.cbor` log + O(Supergroups) Value-Edge catalog.

use crate::compact::extract_snapshot_refs;
pub use crate::compact::{decode_commit, put_commit};
#[cfg(test)]
pub(crate) use crate::lance_write::encode_commit;
use crate::objstore::{Store, store_error};
use crate::{Ctx, store as vs};
use fg_logic::value_edge::resolve_pack_redirect;
use fg_model::{Error, Result, edge::*, ids::Key};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use sqlx::{Row, query, raw_sql, sqlite::*};
use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
const SCHEMA_SQL: &str = include_str!("schema.sql");
pub(crate) type RunSnap = (Option<Vec<u8>>, Option<String>, bool);
fn merge_offsets(base: &mut Vec<u32>, add: &[u32]) {
    base.extend_from_slice(add);
    base.sort_unstable();
    base.dedup();
}
fn parse_del_ref(s: &str) -> Result<(Key, u32)> {
    let Some((h, c)) = s.split_once('#') else { return Ok((s.parse()?, 0)) };
    Ok((h.parse()?, c.parse().map_err(|_| Error::Corrupt("bad del count".into()))?))
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceGroup {
    pub seq: u64,
    pub group: Key,
    pub del_seq: u64,
    pub del_bitmap: DelBitmap,
}
#[derive(Clone)]
pub struct StoreCatalog {
    pub(crate) pool: SqlitePool,
    pub(crate) commit_lock: Arc<tokio::sync::Mutex<()>>,
    pub(crate) last_snapped: Arc<AtomicU64>,
    pub(crate) dirty_gen: Arc<AtomicU64>,
    pub(crate) snapped_gen: Arc<AtomicU64>,
    next_seq: Arc<AtomicU64>,
}
impl StoreCatalog {
    async fn init(pool: SqlitePool) -> Result<Self> {
        raw_sql(SCHEMA_SQL).execute(&pool).await.ctx("init schema")?;
        Ok(Self {
            pool,
            commit_lock: Arc::new(tokio::sync::Mutex::new(())),
            last_snapped: Arc::new(AtomicU64::new(u64::MAX)),
            dirty_gen: Arc::new(AtomicU64::new(0)),
            snapped_gen: Arc::new(AtomicU64::new(0)),
            next_seq: Arc::new(AtomicU64::new(0)),
        })
    }
    pub fn mark_dirty(&self) {
        self.dirty_gen.fetch_add(1, Ordering::Release);
    }
    pub async fn open(path: &str) -> Result<Self> {
        let o = SqliteConnectOptions::from_str(&format!("sqlite://{path}")).ctx("ve url")?;
        let o = o
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .busy_timeout(std::time::Duration::from_secs(10));
        let pool = SqlitePoolOptions::new().max_connections(1).connect_with(o).await.ctx("open ve")?;
        let _ = raw_sql("PRAGMA wal_autocheckpoint = 4000").execute(&pool).await;
        Self::init(pool).await
    }
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
    pub async fn open_memory() -> Result<Self> {
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.ctx("ve")?;
        Self::init(p).await
    }
    pub(crate) async fn all(&self, sql: &'static str) -> Result<Vec<SqliteRow>> {
        query(sql).fetch_all(&self.pool).await.ctx("query")
    }
    pub(crate) async fn all_k(&self, sql: &'static str, k: &str) -> Result<Vec<SqliteRow>> {
        query(sql).bind(k).fetch_all(&self.pool).await.ctx("query")
    }
    pub(crate) async fn one(&self, sql: &'static str, k: &str) -> Result<Option<SqliteRow>> {
        query(sql).bind(k).fetch_optional(&self.pool).await.ctx("query")
    }
    async fn meta_u64(&self, key: &str) -> Result<u64> {
        let r = self.one("SELECT val FROM commit_meta WHERE key=?1", key).await?;
        Ok(r.map_or(0, |r| r.get::<i64, _>(0) as u64))
    }
    pub async fn last_commit_seq(&self) -> Result<u64> {
        self.meta_u64("last_commit_seq").await
    }
    pub async fn epoch(&self) -> Result<u64> {
        self.meta_u64("epoch").await
    }
    /// Validates CAS & tombstones, auto-spills deletions, and reserves the next monotonic commit seq.
    pub async fn stage_commit(
        &self,
        store: &Store,
        mut ops: Vec<CommitOp>,
        now_ms: i64,
    ) -> Result<(CommitRecord, BTreeMap<Key, u32>)> {
        let _guard = self.commit_lock.lock().await;
        self.validate_pre_commit(&ops).await?;
        let spilled = self.maybe_spill_deletions(store, &mut ops).await?;
        let seq = self.next_seq.load(Ordering::Relaxed).max(self.last_commit_seq().await?) + 1;
        self.next_seq.store(seq, Ordering::Relaxed);
        Ok((CommitRecord { seq, epoch: self.epoch().await?, timestamp_ms: now_ms, ops }, spilled))
    }
    /// Applies a previously staged and landed commit record into SQLite.
    pub async fn apply_staged(
        &self,
        store: &Store,
        record: &CommitRecord,
        spilled: &BTreeMap<Key, u32>,
    ) -> Result<()> {
        let _guard = self.commit_lock.lock().await;
        self.apply_record(store, record, spilled).await
    }
    /// Validates CAS & tombstones, auto-spills deletions, writes `_commits/<seq>.cbor`, applies in SQLite.
    pub async fn commit(&self, store: &Store, ops: Vec<CommitOp>, now_ms: i64) -> Result<CommitRecord> {
        let (record, spilled) = self.stage_commit(store, ops, now_ms).await?;
        put_commit(store, &record).await?;
        self.apply_staged(store, &record, &spilled).await?;
        Ok(record)
    }
    async fn maybe_spill_deletions(&self, st: &Store, ops: &mut [CommitOp]) -> Result<BTreeMap<Key, u32>> {
        use CommitOp::DeleteRows;
        let q = "SELECT del_bitmap, del_ref FROM sources WHERE source_id=?1 AND seq=?2";
        let mut counts = BTreeMap::new();
        for op in ops.iter_mut() {
            let DeleteRows { source_id: s, seq, added_offsets: a, spilled_hash: sp @ None, .. } = op else {
                continue;
            };
            let r = query(q).bind(&*s).bind(*seq as i64).fetch_optional(&self.pool).await.ctx("del")?;
            let mut offs = match r.map(|r| (r.get::<Option<String>, _>(1), r.get::<Option<Vec<u8>>, _>(0))) {
                Some((Some(h), _)) => vs::read_spilled_deletion(st, parse_del_ref(&h)?.0).await?,
                Some((None, Some(b))) => vs::decode_roaring(&b)?,
                _ => Vec::new(),
            };
            merge_offsets(&mut offs, a);
            let cap = INLINE_DEL_BITMAP_MAX;
            if offs.len() * 4 > cap || vs::encode_roaring(&offs)?.len() > cap {
                let h = vs::write_spilled_deletion(st, &offs).await?;
                counts.insert(h, offs.len() as u32);
                (*sp, *a) = (Some(h), Vec::new());
            }
        }
        Ok(counts)
    }
    /// Replays `_commits/` after `last_commit_seq`, then writes `EpochFence` at `max_seq + 1`.
    pub async fn takeover_and_replay(&self, store: &Store, holder: &str, now_ms: i64) -> Result<u64> {
        let after = self.last_commit_seq().await?;
        let parse = |m: object_store::ObjectMeta| async move {
            let s = m.location.filename().and_then(|n| n.strip_suffix(".cbor")).and_then(|s| s.parse().ok());
            Ok(s.filter(|&seq| seq > after).map(|seq| (seq, m.location)))
        };
        let stream = store.inner.list(Some(&Path::from("_commits"))).try_filter_map(parse);
        let mut keys: Vec<(u64, Path)> = stream.try_collect().await.map_err(store_error)?;
        keys.sort_by_key(|(seq, _)| *seq);
        use futures::StreamExt;
        let fetched: Vec<bytes::Bytes> = futures::stream::iter(keys)
            .map(|(_, path)| async move {
                store.inner.get(&path).await.map_err(store_error)?.bytes().await.map_err(store_error)
            })
            .buffered(16)
            .try_collect()
            .await?;
        for b in fetched {
            self.apply_record(store, &decode_commit(&b)?, &BTreeMap::new()).await?;
        }
        let next = self.epoch().await? + 1;
        self.commit(store, vec![CommitOp::EpochFence { new_epoch: next, holder: holder.into() }], now_ms)
            .await?;
        Ok(next)
    }
    async fn ensure_live(&self, c: &str) -> Result<()> {
        let ok = !self.is_tombstoned(c).await?;
        ok.then_some(()).ok_or_else(|| Error::Conflict(format!("cannot reference tombstoned container {c}")))
    }
    pub async fn ensure_containers_live(&self, refs: &[String]) -> Result<()> {
        for r in refs {
            self.ensure_live(r).await?;
        }
        Ok(())
    }
    async fn validate_pre_commit(&self, ops: &[CommitOp]) -> Result<()> {
        use CommitOp::*;
        let cas_q = "SELECT del_seq FROM sources WHERE source_id=?1 AND seq=?2";
        for op in ops {
            match op {
                AppendSource { group, .. } => self.ensure_live(&group_path(*group)).await?,
                CompactSource { source_id: s, old_seqs, new_group, .. } => {
                    self.ensure_live(&group_path(*new_group)).await?;
                    for &(seq, exp) in old_seqs {
                        let r = query(cas_q).bind(s).bind(seq as i64).fetch_optional(&self.pool).await;
                        let act = r.ctx("cas")?.map(|r| r.get::<i64, _>(0) as u64);
                        if act != Some(exp) {
                            return Err(Error::Conflict(format!("CAS {s}[{seq}]: {exp} != {act:?}")));
                        }
                    }
                }
                SetPackRedirect { new_pack_id: p, .. } => self.ensure_live(&vs::blob_pack_path(*p)).await?,
                SetSupergroupEpack { epack_ref: r, .. }
                | RegisterKeyMapRun { run_ref: r, .. }
                | SetExternalPin { container_ref: r, .. } => self.ensure_live(r).await?,
                RecordRun { snapshot_inline: i, snapshot_path: sp, .. } => {
                    if i.as_ref().is_some_and(|b| b.len() > INLINE_SNAPSHOT_MAX) {
                        return Err(Error::Invalid(format!("inline snapshot > {INLINE_SNAPSHOT_MAX}B")));
                    }
                    if let Some(p) = sp {
                        self.ensure_live(p).await?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    async fn apply_record(&self, st: &Store, rec: &CommitRecord, sp_cnt: &BTreeMap<Key, u32>) -> Result<()> {
        let mut tx = self.pool.begin().await.ctx("begin ve tx")?;
        self.apply_record_tx(&mut tx, st, rec, sp_cnt).await?;
        tx.commit().await.ctx("commit ve tx")
    }
    pub async fn apply_record_tx(
        &self,
        tx: &mut sqlx::SqliteConnection,
        st: &Store,
        rec: &CommitRecord,
        sp_cnt: &BTreeMap<Key, u32>,
    ) -> Result<()> {
        use CommitOp::*;
        macro_rules! ex { ($sql:expr $(, $a:expr)*) => {{ query($sql)$(.bind($a))*.execute(&mut *tx).await.ctx("ve")?; }}; }
        macro_rules! rep { ($t:literal, $v:literal $(, $a:expr)*) => { ex!(concat!("INSERT OR REPLACE INTO ", $t, " VALUES (", $v, ")"), $($a),*) }; }
        let (src_ins, k) =
            ("INSERT OR REPLACE INTO sources VALUES (?1,?2,?3,0,NULL,NULL)", |x: &Key| x.to_string());
        for op in &rec.ops {
            match op {
                EpochFence { new_epoch: e, .. } => rep!("commit_meta", "'epoch',?1", *e as i64),
                AppendSource { source_id: s, seq, group: g } => ex!(src_ins, s, *seq as i64, k(g)),
                DeleteRows { source_id: s, seq, del_seq: d, added_offsets: add, spilled_hash: sp } => {
                    let (blob, spill) = match sp {
                        Some(h) => {
                            let c = match sp_cnt.get(h) {
                                Some(&c) => c,
                                None => vs::read_spilled_deletion(st, *h).await.map_or(0, |v| v.len() as u32),
                            };
                            (None, Some(format!("{h}#{c}")))
                        }
                        None => {
                            let q = "SELECT del_bitmap FROM sources WHERE source_id=?1 AND seq=?2";
                            let r = query(q).bind(s).bind(*seq as i64).fetch_optional(&mut *tx).await;
                            let b = r.ctx("rb")?.and_then(|r| r.get::<Option<Vec<u8>>, _>(0));
                            let mut offs = b.map(|b| vs::decode_roaring(&b)).transpose()?.unwrap_or_default();
                            merge_offsets(&mut offs, add);
                            (Some(vs::encode_roaring(&offs)?), None)
                        }
                    };
                    let q = "UPDATE sources SET del_seq=?1,del_bitmap=?2,del_ref=?3 WHERE source_id=?4 AND seq=?5";
                    ex!(q, *d as i64, blob, spill, s, *seq as i64)
                }
                CompactSource { source_id: s, old_seqs, new_seq, new_group: g } => {
                    for &(o, _) in old_seqs {
                        ex!("DELETE FROM sources WHERE source_id=?1 AND seq=?2", s, o as i64)
                    }
                    ex!(src_ins, s, *new_seq as i64, k(g))
                }
                SetSupergroupDone { supergroup: s, canon_fn: f, mask: m, del_seq: d, done_bits: b } => {
                    rep!("supergroup_done", "?1,?2,?3,?4,?5", k(s), k(f), k(m), *d as i64, b.0.as_slice())
                }
                SetSupergroupEpack { supergroup: s, edge: e, epack_ref: r } => {
                    rep!("supergroup_epacks", "?1,?2,?3", k(s), k(e), r)
                }
                RegisterKeyMapRun { map_id: m, level: l, run_ref: r } => {
                    rep!("key_map_runs", "?1,?2,?3", m, *l as i64, r)
                }
                DropKeyMapRuns { map_id: m, run_refs } => {
                    for r in run_refs {
                        ex!("DELETE FROM key_map_runs WHERE map_id=?1 AND run_ref=?2", m, r);
                    }
                }
                SetPackRedirect { old_pack_id: o, new_pack_id: n } => {
                    rep!("pack_redirect", "?1,?2", *o as i64, *n as i64)
                }
                SetFnKeep { new_fn: n, old_fn: o } => rep!("fn_keep", "?1,?2", k(n), k(o)),
                SetFnIndexMode { canon_fn: f, mode } => {
                    let m = if matches!(mode, FnIndexMode::ValueIndexed) { "value" } else { "group" };
                    rep!("fn_index_mode", "?1,?2", k(f), m)
                }
                RecordRun { run_id: r, project: p, snapshot_inline: i, snapshot_path: sp, pinned } => {
                    rep!("runs", "?1,?2,?3,?4,?5", r, p, i.as_deref(), sp.as_deref(), i64::from(*pinned))
                }
                SetExternalPin { owner_project: o, container_ref: c, held_by_project: h } => {
                    ex!("INSERT OR IGNORE INTO external_pins VALUES (?1,?2,?3)", o, c, h)
                }
                ClearExternalPins { held_by_project: h } => {
                    ex!("DELETE FROM external_pins WHERE held_by_project=?1", h)
                }
                Tombstone { container_ref: c, tombstoned_at_ms: t } => {
                    ex!("INSERT OR IGNORE INTO tombstones VALUES (?1,?2)", c, *t)
                }
            }
        }
        rep!("commit_meta", "'last_commit_seq',?1", rec.seq as i64);
        Ok(())
    }
    pub async fn supergroup_done(&self, sg: Key, f: Key, m: Key, ds: u64) -> Result<DoneBits> {
        Ok(self.supergroup_done_batch(&[(sg, f, m, ds)]).await?.into_iter().next().unwrap_or_default())
    }
    pub async fn supergroup_done_batch(&self, keys: &[(Key, Key, Key, u64)]) -> Result<Vec<DoneBits>> {
        let mut found: BTreeMap<(String, String, String, u64), DoneBits> = BTreeMap::new();
        for chunk in keys.chunks(200) {
            let (ph, cols) = (vec!["(?,?,?,?)"; chunk.len()].join(","), "supergroup,canon_fn,mask,del_seq");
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
        let get = |&(s, f, m, d): &(Key, Key, Key, u64)| {
            found.get(&(s.to_string(), f.to_string(), m.to_string(), d)).copied().unwrap_or_default()
        };
        Ok(keys.iter().map(get).collect())
    }
    pub async fn all_live_containers(&self) -> Result<BTreeSet<String>> {
        self.live_containers_inner(None).await
    }
    pub async fn all_live_containers_with_store(&self, store: &Store) -> Result<BTreeSet<String>> {
        self.live_containers_inner(Some(store)).await
    }
    async fn live_containers_inner(&self, store: Option<&Store>) -> Result<BTreeSet<String>> {
        let mut live = BTreeSet::new();
        for r in self.all("SELECT group_hash, del_ref FROM sources").await? {
            live.insert(group_path(r.get::<String, _>(0).parse()?));
            if let Some(h) = r.get::<Option<String>, _>(1) {
                live.insert(deletion_path(parse_del_ref(&h)?.0));
            }
        }
        let u = "SELECT epack_ref FROM supergroup_epacks UNION ALL SELECT run_ref FROM key_map_runs \
                 UNION ALL SELECT snapshot_path FROM runs WHERE snapshot_path IS NOT NULL AND pinned = 1 \
                 UNION ALL SELECT container_ref FROM external_pins";
        live.extend(self.all(u).await?.into_iter().map(|r| r.get::<String, _>(0)));
        for r in self.all("SELECT run_id, snapshot_inline, snapshot_path FROM runs WHERE pinned = 1").await? {
            if let Some(b) = match (r.get::<Option<Vec<u8>>, _>(1), r.get::<Option<String>, _>(2), store) {
                (Some(b), _, _) => Some(b),
                (None, Some(_), Some(st)) => {
                    vs::load_run_snapshot(st, self, &r.get::<String, _>(0)).await.ok().flatten()
                }
                _ => None,
            } {
                extract_snapshot_refs(&b, &mut live);
            }
        }
        self.add_coordinator_live(&mut live).await?;
        let redir = self.pack_redirects().await?;
        let ex: Vec<_> = live.iter().filter_map(|c| vs::parse_blob_pack_id(c)).collect();
        live.extend(ex.into_iter().map(|id| vs::blob_pack_path(resolve_pack_redirect(id, &redir))));
        Ok(live)
    }
    pub async fn supergroup_epacks(&self, sg: &str) -> Result<BTreeMap<String, String>> {
        let q = "SELECT edge, epack_ref FROM supergroup_epacks WHERE supergroup=?1";
        Ok(self.all_k(q, sg).await?.into_iter().map(|r| (r.get(0), r.get(1))).collect())
    }
    pub async fn prune_tombstones(&self, refs: &[String]) -> Result<()> {
        let mut tx = self.pool.begin().await.ctx("prune")?;
        let q = "DELETE FROM tombstones WHERE container_ref=?1";
        for r in refs {
            query(q).bind(r).execute(&mut *tx).await.ctx("prune")?;
        }
        tx.commit().await.ctx("prune")
    }
    pub async fn source_groups(&self, source_id: &str) -> Result<Vec<SourceGroup>> {
        let q = "SELECT seq, group_hash, del_seq, del_bitmap, del_ref FROM sources WHERE source_id=?1 ORDER BY seq ASC";
        let mut out = Vec::new();
        for r in self.all_k(q, source_id).await? {
            let del_bitmap = match (r.get::<Option<String>, _>(4), r.get::<Option<Vec<u8>>, _>(3)) {
                (Some(h), _) => parse_del_ref(&h).map(|(hash, count)| DelBitmap::Spilled { hash, count })?,
                (None, Some(b)) => DelBitmap::from_offsets(vs::decode_roaring(&b)?),
                _ => DelBitmap::Empty,
            };
            let (seq, g, del_seq) =
                (r.get::<i64, _>(0) as u64, r.get::<String, _>(1).parse()?, r.get::<i64, _>(2) as u64);
            out.push(SourceGroup { seq, group: g, del_seq, del_bitmap });
        }
        Ok(out)
    }
}
#[cfg(test)]
#[path = "tests/commit.rs"]
mod tests;
