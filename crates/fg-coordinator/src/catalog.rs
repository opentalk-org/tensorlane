//! Value-Edge coordinator catalog backed by `fg_store::commit::StoreCatalog` and a co-located
//! SQLite metadata index (`fg_model::record::SQLITE_SCHEMA`) that snapshots atomically via
//! `StoreCatalog::snapshot_sqlite` / `restore_sqlite`.

use crate::catalog_put::{CatalogEdit, PutRow, apply_edit, bind_json, bind_json_as, failed, retire_file};
use fg_model::fleet::{Chain, LinkRow, Pack, ValueRow, Worker};
use fg_model::ids::{FileId, JobId, TableId};
use fg_model::record::{
    Coverage, File, Head, Query, Record, SQLITE_SCHEMA, Table, TableKind, Version, VersionKind,
};
use fg_model::{Error, Result};
use fg_store::commit::StoreCatalog;
use sqlx::{FromRow, Row, SqlitePool, query, query_as, raw_sql};
use std::collections::BTreeMap;
use std::ops::Range;

#[derive(Clone, Debug)]
pub(crate) struct Advance {
    pub(crate) table: TableId,
    pub(crate) from: Option<u64>,
    pub(crate) to: u64,
    pub(crate) lance: Option<u64>,
    pub(crate) kind: VersionKind,
    pub(crate) rows: u64,
    pub(crate) job: Option<JobId>,
    pub(crate) files: Vec<File>,
    pub(crate) coverage: Vec<Coverage>,
    pub(crate) stats: Vec<(FileId, String, f64, f64)>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RoundRecord {
    pub(crate) round: u64,
    pub(crate) advances: Vec<Advance>,
    pub(crate) packs: Vec<Pack>,
    pub(crate) retired: Vec<(TableId, FileId)>,
    pub(crate) chains: Vec<Chain>,
    pub(crate) links: Vec<LinkRow>,
    pub(crate) values: Vec<ValueRow>,
    pub(crate) coverage: Vec<Coverage>,
    pub(crate) edits: Vec<(TableId, CatalogEdit)>,
    pub(crate) counters: Vec<(String, u64)>,
    pub(crate) workers: Vec<Worker>,
    pub(crate) logged: Option<u64>,
}

#[derive(Clone)]
pub struct Catalog {
    ve: StoreCatalog,
    pub(crate) pool: SqlitePool,
}

impl Catalog {
    async fn init(ve: StoreCatalog, pool: SqlitePool) -> Result<Self> {
        raw_sql(SQLITE_SCHEMA).execute(&pool).await.map_err(failed("init schema"))?;
        let _ = raw_sql("PRAGMA wal_checkpoint(TRUNCATE)").execute(&pool).await;
        Ok(Self { ve, pool })
    }

    pub async fn has_external_files(&self, t: TableId) -> Result<bool> {
        let row = sqlx::query(
            "SELECT 1 FROM files INDEXED BY files_ext WHERE table_id = ?1 AND retired IS NULL AND instr(extra, 'ext_parquet') > 0 LIMIT 1",
        )
                .bind(t.0 as i64)
                .fetch_optional(&self.pool)
                .await
                .map_err(failed("ext"))?;
        Ok(row.is_some())
    }

    pub async fn has_source_seq(&self, src: &str, seq: u64) -> bool {
        sqlx::query("SELECT 1 FROM sources WHERE source_id = ?1 AND seq = ?2 LIMIT 1")
            .bind(src)
            .bind(seq as i64)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()
            .is_some()
    }

    pub async fn open(path: &str) -> Result<Self> {
        let ve = StoreCatalog::open(path).await?;
        let pool = ve.pool().clone();
        Self::init(ve, pool).await
    }

    /// Restores `_catalog/snapshot.sqlite.zst` when `path` does not exist yet, opens the unified
    /// catalog, and replays any `_commits/` newer than the snapshot.
    pub async fn open_or_restore(store: &fg_store::objstore::Store, path: &str) -> Result<Self> {
        let p = std::path::Path::new(path);
        let existed = p.exists();
        if !existed {
            let _ = StoreCatalog::restore_sqlite(store, p).await?;
        }
        let cat = Self::open(path).await?;
        if !existed {
            let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default().as_millis() as i64;
            cat.ve().takeover_and_replay(store, "restore", now).await?;
        }
        Ok(cat)
    }

    pub async fn open_memory() -> Result<Self> {
        Self::from_store(StoreCatalog::open_memory().await?).await
    }

    pub async fn from_store(ve: StoreCatalog) -> Result<Self> {
        let pool = ve.pool().clone();
        Self::init(ve, pool).await
    }

    pub fn ve(&self) -> &StoreCatalog {
        &self.ve
    }

    pub async fn rows<T>(&self, q: Query) -> Result<Vec<T>>
    where
        T: Record + for<'r> FromRow<'r, sqlx::sqlite::SqliteRow>,
    {
        let mut sql = format!("SELECT * FROM \"{}\"", T::TABLE);
        if let Some(f) = &q.filter {
            sql.push_str(" WHERE ");
            sql.push_str(f);
        }
        if let Some(o) = &q.order {
            sql.push_str(" ORDER BY ");
            sql.push_str(o);
        }
        if let Some(l) = q.limit {
            sql.push_str(&format!(" LIMIT {l}"));
        }
        let mut s = query_as::<_, T>(sqlx::AssertSqlSafe(sql));
        for b in &q.binds {
            s = bind_json_as(s, b);
        }
        s.fetch_all(&self.pool).await.map_err(failed("rows"))
    }

    pub async fn put<T: PutRow>(&self, rows: &[T]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await.map_err(failed("put tx"))?;
        for r in rows {
            r.put_tx(&mut tx).await?;
        }
        tx.commit().await.map_err(failed("put commit"))?;
        self.ve.mark_dirty();
        Ok(())
    }

    pub async fn delete<T: Record>(&self, q: Query) -> Result<u64> {
        let mut sql = format!("DELETE FROM \"{}\"", T::TABLE);
        if let Some(f) = &q.filter {
            sql.push_str(" WHERE ");
            sql.push_str(f);
        }
        let mut s = query(sqlx::AssertSqlSafe(sql));
        for b in &q.binds {
            s = bind_json(s, b);
        }
        let n = s.execute(&self.pool).await.map_err(failed("delete"))?.rows_affected();
        if n > 0 {
            self.ve.mark_dirty();
        }
        Ok(n)
    }

    pub async fn fail_unfinished(&self) -> Result<u64> {
        let q = "UPDATE jobs SET status='failed', finished=?1, error=COALESCE(error,'coordinator restarted') WHERE status IN ('queued','running')";
        let n = query(q)
            .bind(crate::jobs::now())
            .execute(&self.pool)
            .await
            .map_err(failed("fail_unfinished"))?
            .rows_affected();
        if n > 0 {
            self.ve.mark_dirty();
        }
        Ok(n)
    }

    pub async fn table_id(&self, name: &str) -> Result<Option<TableId>> {
        let q = "SELECT id FROM tables WHERE name=?1 AND dropped IS NULL";
        let r = query(q).bind(name).fetch_optional(&self.pool).await.map_err(failed("table_id"))?;
        Ok(r.map(|r| TableId(r.get::<i64, _>(0) as u64)))
    }

    pub async fn table_row(&self, t: TableId) -> Result<Table> {
        query_as::<_, Table>("SELECT * FROM tables WHERE id=?1")
            .bind(t)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("table_row"))?
            .ok_or_else(|| Error::NotFound(format!("table {}", t.0)))
    }

    pub async fn tables(&self) -> Result<Vec<Table>> {
        query_as::<_, Table>("SELECT * FROM tables WHERE dropped IS NULL ORDER BY id")
            .fetch_all(&self.pool)
            .await
            .map_err(failed("tables"))
    }

    pub async fn create_table(&self, name: &str) -> Result<TableId> {
        self.table(name, TableKind::Editable).await
    }

    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        Ok(self.tables_of(&[name], kind, crate::blocks::CHUNK).await?[0].0)
    }

    pub async fn tables_of(
        &self,
        names: &[&str],
        kind: TableKind,
        chunk: u64,
    ) -> Result<Vec<(TableId, Option<Range<u64>>)>> {
        let mut tx = self.pool.begin().await.map_err(failed("tables_of tx"))?;
        let mut out = Vec::with_capacity(names.len());
        for &name in names {
            if let Some(r) = query("SELECT id, kind FROM tables WHERE name=?1 AND dropped IS NULL")
                .bind(name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(failed("tables_of"))?
            {
                let id = TableId(r.get::<i64, _>(0) as u64);
                let existing: TableKind = r.get(1);
                if existing != kind {
                    return Err(Error::Invalid(format!(
                        "table {name:?} is already {existing:?}, cannot use as {kind:?}"
                    )));
                }
                out.push((id, None));
            } else {
                let id = TableId(reserve_tx(&mut tx, "tables", 1).await?.start);
                let blk = reserve_tx(&mut tx, &format!("block:{}", id.0), chunk).await?;
                let row = Table {
                    id,
                    name: name.into(),
                    kind,
                    defined: crate::jobs::now(),
                    project_id: 1,
                    index_cols: "[]".into(),
                    ..Default::default()
                };
                row.put_tx(&mut tx).await?;
                out.push((id, Some(blk)));
            }
        }
        tx.commit().await.map_err(failed("tables_of commit"))?;
        self.ve.mark_dirty();
        Ok(out)
    }

    pub async fn reserve_many(&self, wanted: &[(String, u64)]) -> Result<Vec<Range<u64>>> {
        let mut tx = self.pool.begin().await.map_err(failed("reserve tx"))?;
        let mut out = Vec::with_capacity(wanted.len());
        for (name, n) in wanted {
            out.push(reserve_tx(&mut tx, name, *n).await?);
        }
        tx.commit().await.map_err(failed("reserve commit"))?;
        self.ve.mark_dirty();
        Ok(out)
    }

    pub async fn head(&self, t: TableId) -> Result<Option<u64>> {
        Ok(self.head_row(t).await?.map(|h| h.version))
    }

    pub async fn head_row(&self, t: TableId) -> Result<Option<Head>> {
        query_as::<_, Head>("SELECT * FROM heads WHERE table_id=?1")
            .bind(t)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("head_row"))
    }

    pub(crate) async fn commit(&self, rec: &RoundRecord) -> Result<()> {
        self.commit_with_ve(rec, None).await
    }
    pub(crate) async fn commit_with_ve(
        &self,
        rec: &RoundRecord,
        ve: Option<(
            &fg_store::objstore::Store,
            &fg_model::edge::CommitRecord,
            &BTreeMap<fg_model::ids::Key, u32>,
        )>,
    ) -> Result<()> {
        for p in &rec.packs {
            let path = fg_store::store::blob_pack_path(p.id.0);
            if self.ve.is_tombstoned(&path).await? {
                return Err(Error::Transient(format!("pack {} is retired", p.id.0)));
            }
        }
        let mut tx = self.pool.begin().await.map_err(failed("commit tx"))?;
        if let Some((store, crecord, spilled)) = ve {
            self.ve.apply_record_tx(&mut tx, store, crecord, spilled).await?;
        }
        let now = crate::jobs::now();
        let mut heads: BTreeMap<TableId, u64> = BTreeMap::new();
        for a in &rec.advances {
            let cur = query("SELECT version FROM heads WHERE table_id=?1")
                .bind(a.table)
                .fetch_optional(&mut *tx)
                .await
                .map_err(failed("head check"))?
                .map(|r| r.get::<i64, _>(0) as u64);
            if cur != a.from {
                return Err(Error::Conflict(format!(
                    "table {} head is {cur:?}, expected {:?}",
                    a.table.0, a.from
                )));
            }
            let lance = a.lance.unwrap_or(a.to);
            Head { table_id: a.table, version: a.to, lance }.put_tx(&mut tx).await?;
            Version {
                table_id: a.table,
                version: a.to,
                job: a.job,
                committed: now,
                rows: a.rows,
                lance,
                kind: a.kind,
                round: (rec.round > 0).then_some(rec.round as i64),
            }
            .put_tx(&mut tx)
            .await?;
            for f in &a.files {
                f.put_tx(&mut tx).await?;
            }
            for c in &a.coverage {
                c.put_tx(&mut tx).await?;
            }
            heads.insert(a.table, a.to);
        }
        self.record_ve_round_meta_tx(&mut tx, &rec.advances).await?;
        for &(t, fid) in &rec.retired {
            retire_file(&mut tx, fid, heads.get(&t).copied().unwrap_or(0)).await?;
            query("DELETE FROM sources WHERE source_id=?1 AND seq=?2")
                .bind(format!("t{}", t.0))
                .bind(fid.0 as i64)
                .execute(&mut *tx)
                .await
                .map_err(failed("retire_source"))?;
        }
        for p in &rec.packs {
            p.put_tx(&mut tx).await?;
        }
        for c in &rec.chains {
            c.put_tx(&mut tx).await?;
        }
        for l in &rec.links {
            l.put_tx(&mut tx).await?;
        }
        for v in &rec.values {
            v.put_tx(&mut tx).await?;
        }
        for c in &rec.coverage {
            c.put_tx(&mut tx).await?;
        }
        for (t, e) in &rec.edits {
            apply_edit(&mut tx, *t, e).await?;
        }
        for w in &rec.workers {
            w.put_tx(&mut tx).await?;
        }
        for (name, next) in &rec.counters {
            let q = "INSERT INTO counters VALUES (?1,?2) ON CONFLICT(name) DO UPDATE SET next=MAX(next,excluded.next)";
            query(q).bind(name).bind(*next as i64).execute(&mut *tx).await.map_err(failed("counter"))?;
        }
        if let Some(r) = rec.logged {
            let q = "INSERT OR REPLACE INTO meta VALUES ('logged_round', ?1)";
            query(q).bind(r.to_string()).execute(&mut *tx).await.map_err(failed("logged"))?;
        }
        tx.commit().await.map_err(failed("commit"))?;
        self.ve.mark_dirty();
        Ok(())
    }
}

async fn reserve_tx(tx: &mut sqlx::SqliteConnection, name: &str, n: u64) -> Result<Range<u64>> {
    let cur = query("SELECT next FROM counters WHERE name=?1")
        .bind(name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(failed("reserve"))?
        .map_or(1u64, |r| r.get::<i64, _>(0) as u64);
    query("INSERT OR REPLACE INTO counters VALUES (?1, ?2)")
        .bind(name)
        .bind((cur + n) as i64)
        .execute(&mut *tx)
        .await
        .map_err(failed("reserve"))?;
    Ok(cur..cur + n)
}
