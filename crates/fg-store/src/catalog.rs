//! The catalog over `sqlx`: SQLite (WAL) now, with the schema files and row types of `fg-model`.
//! The head of each table is the visibility point; one transaction advances every head of a round,
//! with its versions, files and coverage, or none of them.

use crate::Ctx;
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::record::{
    Args, Coverage, File, Head, Job, Recipe, SQLITE_SCHEMA, Table, TableKind, Time, Version,
};
use fg_model::{Error, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};
use sqlx::{query, query_as, raw_sql};
use std::time::SystemTime;

/// One table's step in a commit round: its head moves from `from` (no head yet: `None`) to `to`.
#[derive(Clone, Debug)]
pub struct Advance {
    pub table: TableId,
    pub from: Option<u64>,
    pub to: u64,
    /// Rows the version adds.
    pub rows: u64,
    pub job: Option<JobId>,
    pub files: Vec<File>,
    pub coverage: Vec<Coverage>,
}

#[derive(Clone, Debug)]
pub struct Catalog {
    pool: SqlitePool,
}

pub(crate) fn now() -> Time {
    let d = SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970");
    Time(d.as_micros() as i64)
}

fn i(n: u64) -> i64 {
    i64::try_from(n).expect("catalog numbers fit i64")
}

impl Catalog {
    /// Opens (or creates) the SQLite catalog at `path`.
    pub async fn open(path: &str) -> Result<Catalog> {
        let opts = SqliteConnectOptions::new().filename(path).create_if_missing(true);
        let opts = opts.journal_mode(SqliteJournalMode::Wal);
        let pool = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await.ctx("catalog")?;
        raw_sql(SQLITE_SCHEMA).execute(&pool).await.ctx("catalog schema")?;
        Ok(Catalog { pool })
    }

    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// A new editable table; names are unique.
    pub async fn create_table(&self, name: &str) -> Result<TableId> {
        let mut tx = self.pool.begin().await.ctx("catalog")?;
        let taken = query("SELECT 1 FROM tables WHERE name = ?").bind(name).fetch_optional(&mut *tx);
        if taken.await.ctx("catalog")?.is_some() {
            return Err(Error::Invalid(format!("table {name:?} exists")));
        }
        let insert = "INSERT INTO tables (name, kind, defined) VALUES (?, ?, ?) RETURNING id";
        let q = query_as::<_, (TableId,)>(insert).bind(name).bind(TableKind::Editable).bind(now());
        let (id,) = q.fetch_one(&mut *tx).await.ctx("catalog")?;
        tx.commit().await.ctx("catalog")?;
        Ok(id)
    }

    /// Table `name` of `kind`, created when missing; an existing table of another kind is refused.
    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        let q = query_as::<_, Table>("SELECT * FROM tables WHERE name = ?").bind(name);
        match q.fetch_optional(&self.pool).await.ctx("catalog")? {
            Some(t) if t.kind == kind => Ok(t.id),
            Some(t) => Err(Error::Invalid(format!("table {name:?} is {:?}, not {kind:?}", t.kind))),
            None => {
                let insert = "INSERT INTO tables (name, kind, defined) VALUES (?, ?, ?) RETURNING id";
                let q = query_as::<_, (TableId,)>(insert).bind(name).bind(kind).bind(now());
                Ok(q.fetch_one(&self.pool).await.ctx("catalog")?.0)
            }
        }
    }

    pub async fn table_id(&self, name: &str) -> Result<Option<TableId>> {
        let q = query_as::<_, (TableId,)>("SELECT id FROM tables WHERE name = ?").bind(name);
        Ok(q.fetch_optional(&self.pool).await.ctx("catalog")?.map(|r| r.0))
    }

    pub async fn tables(&self) -> Result<Vec<Table>> {
        let q = query_as("SELECT * FROM tables ORDER BY id");
        q.fetch_all(&self.pool).await.ctx("catalog")
    }

    pub async fn head(&self, t: TableId) -> Result<Option<u64>> {
        let q = query_as::<_, Head>("SELECT * FROM heads WHERE table_id = ?").bind(t);
        Ok(q.fetch_optional(&self.pool).await.ctx("catalog")?.map(|h| h.version))
    }

    pub async fn versions(&self, t: TableId) -> Result<Vec<Version>> {
        let q = query_as("SELECT * FROM versions WHERE table_id = ? ORDER BY version").bind(t);
        q.fetch_all(&self.pool).await.ctx("catalog")
    }

    /// Makes `op_key` the current recipe of `column`, reading the columns `args`.
    pub async fn set_recipe(&self, t: TableId, column: &str, op_key: Key, args: &Args) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO recipes (table_id, column_name, op_key, job, defined, args) VALUES (?, ?, ?, NULL,
            max(?, coalesce((SELECT max(defined) + 1 FROM recipes), 0)), ?)";
        let q = query(sql).bind(t).bind(column).bind(op_key).bind(now()).bind(args);
        q.execute(&self.pool).await.ctx("catalog").map(drop)
    }

    /// The current recipe of each computed column: its latest definition.
    pub async fn recipes(&self, t: TableId) -> Result<Vec<Recipe>> {
        let sql = "SELECT * FROM recipes r WHERE table_id = ? AND defined =
            (SELECT max(defined) FROM recipes WHERE table_id = r.table_id AND column_name = r.column_name)
            ORDER BY column_name";
        query_as(sql).bind(t).fetch_all(&self.pool).await.ctx("catalog")
    }

    /// The files of `t` committed at or before `version`, oldest first.
    pub async fn files(&self, t: TableId, version: u64) -> Result<Vec<File>> {
        let sql = "SELECT * FROM files WHERE table_id = ? AND version <= ? ORDER BY version, id";
        let q = query_as(sql).bind(t).bind(i(version));
        q.fetch_all(&self.pool).await.ctx("catalog")
    }

    /// Committed cell runs of any table under one of `op_keys`: the runs a cache probe searches.
    pub async fn cell_runs(&self, op_keys: &[Key]) -> Result<Vec<File>> {
        let marks = vec!["?"; op_keys.len()].join(", ");
        let sql = format!(
            "SELECT f.* FROM files f JOIN heads h ON h.table_id = f.table_id
            WHERE f.version <= h.version AND f.op_key IN ({marks}) ORDER BY f.version DESC, f.id DESC"
        );
        let q = op_keys.iter().fold(query_as(sqlx::AssertSqlSafe(sql)), |q, k| q.bind(*k));
        q.fetch_all(&self.pool).await.ctx("catalog")
    }

    pub async fn coverage(&self, t: TableId) -> Result<Vec<Coverage>> {
        let q = query_as("SELECT * FROM coverage WHERE table_id = ? ORDER BY fragment, column_name");
        q.bind(t).fetch_all(&self.pool).await.ctx("catalog")
    }

    pub async fn put_job(&self, j: &Job) -> Result<()> {
        let sql = "INSERT OR REPLACE INTO jobs (id, name, status, submitted, started, finished, git_commit, git_dirty_hash, bundle, client_host, pinned) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        let q = query(sql).bind(j.id).bind(&j.name).bind(j.status).bind(j.submitted).bind(j.started);
        let q = q.bind(j.finished).bind(&j.git_commit).bind(&j.git_dirty_hash).bind(j.bundle);
        let q = q.bind(&j.client_host).bind(j.pinned);
        q.execute(&self.pool).await.ctx("catalog").map(drop)
    }

    pub async fn job(&self, id: JobId) -> Result<Option<Job>> {
        let q = query_as("SELECT * FROM jobs WHERE id = ?").bind(id);
        q.fetch_optional(&self.pool).await.ctx("catalog")
    }

    /// One transaction: every head moves from its `from`, or nothing changes.
    pub async fn commit(&self, round: &[Advance]) -> Result<()> {
        let mut tx = self.pool.begin().await.ctx("catalog")?;
        let committed = now();
        for a in round {
            let moved = match a.from {
                None => query(
                    "INSERT INTO heads (table_id, version) SELECT ?, ? WHERE NOT EXISTS (SELECT 1 FROM heads WHERE table_id = ?)",
                )
                .bind(a.table)
                .bind(i(a.to))
                .bind(a.table),
                Some(from) => query("UPDATE heads SET version = ? WHERE table_id = ? AND version = ?")
                    .bind(i(a.to))
                    .bind(a.table)
                    .bind(i(from)),
            };
            if moved.execute(&mut *tx).await.ctx("catalog")?.rows_affected() != 1 {
                let (t, from) = (a.table.0, a.from);
                return Err(Error::Failed(format!("table {t}: head is not {from:?}")));
            }
            let version =
                "INSERT INTO versions (table_id, version, job, committed, rows) VALUES (?, ?, ?, ?, ?)";
            let q = query(version).bind(a.table).bind(i(a.to)).bind(a.job).bind(committed).bind(i(a.rows));
            q.execute(&mut *tx).await.ctx("catalog")?;
            for f in &a.files {
                let q = query("INSERT INTO files (table_id, id, fragment, column_name, op_key, value_type, version, rows, tail_start, tail_end) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
                    .bind(f.table_id)
                    .bind(f.id);
                let q = q.bind(f.fragment).bind(&f.column_name).bind(f.op_key).bind(&f.value_type);
                let q = q.bind(i(f.version)).bind(i(f.rows)).bind(i(f.tail_start)).bind(i(f.tail_end));
                q.execute(&mut *tx).await.ctx("catalog")?;
            }
            for c in &a.coverage {
                let q = query("INSERT OR REPLACE INTO coverage (table_id, fragment, column_name, op_key, files_read, sample) VALUES (?, ?, ?, ?, ?, ?)").bind(c.table_id);
                let q = q.bind(c.fragment).bind(&c.column_name).bind(c.op_key).bind(&c.files_read);
                q.bind(&c.sample).execute(&mut *tx).await.ctx("catalog")?;
            }
        }
        tx.commit().await.ctx("catalog")
    }

    /// Fails every queued or running job: its run ended with the process that hosted it.
    pub async fn fail_unfinished(&self) -> Result<()> {
        let sql = "UPDATE jobs SET status = 'failed', finished = ? WHERE status IN ('queued', 'running')";
        query(sql).bind(now()).execute(&self.pool).await.ctx("catalog").map(drop)
    }

    /// Reserves the next `n` values of counter `name`, which starts at 1: the reservation is
    /// durable before it returns, so no value is handed out twice.
    pub async fn reserve(&self, name: &str, n: u64) -> Result<std::ops::Range<u64>> {
        let sql = "INSERT INTO counters VALUES (?, 1 + ?) ON CONFLICT (name)
            DO UPDATE SET next = next + excluded.next - 1 RETURNING next";
        let q = query_as::<_, (i64,)>(sql).bind(name).bind(i(n));
        let (end,) = q.fetch_one(&self.pool).await.ctx("catalog")?;
        let end = end as u64;
        Ok(end - n..end)
    }

    /// Drops coverage of `column` (its recipe changed or the column was dropped).
    pub async fn drop_coverage(&self, t: TableId, column: &str) -> Result<()> {
        let q = query("DELETE FROM coverage WHERE table_id = ? AND column_name = ?").bind(t).bind(column);
        q.execute(&self.pool).await.ctx("catalog").map(drop)
    }
}

/// `FileId`s as written in coverage rows.
pub fn file_list(files: &[FileId]) -> String {
    let names = files.iter().map(|f| format!("f{}", f.0));
    names.collect::<Vec<_>>().join(",")
}

/// One round's catalog record: table advances and the stateful-call, value, pack and run rows
/// it commits, and the files it retires. `Catalog::commit` takes it once S-cat switches.
pub struct RoundRecord {
    pub round: u64,
    pub advances: Vec<Advance>,
    pub chains: Vec<fg_model::fleet::Chain>,
    pub links: Vec<fg_model::fleet::LinkRow>,
    pub values: Vec<fg_model::fleet::ValueRow>,
    pub packs: Vec<fg_model::fleet::Pack>,
    pub swaps: Vec<fg_model::fleet::Run>,
    pub retired: Vec<(TableId, FileId)>,
}

impl Catalog {
    /// `sqlite://…` or `postgres://…`.
    pub async fn connect(_url: &str) -> Result<Catalog> {
        todo!("S-cat")
    }
    /// F3: the chains of `keys`, in one query.
    pub async fn chains(&self, _keys: &[Key]) -> Result<Vec<fg_model::fleet::Chain>> {
        todo!("S-cat")
    }
    /// F4: the link of chain `call` that read `pos` of `producer`.
    pub async fn link_at(
        &self,
        _call: Key,
        _producer: u32,
        _pos: &fg_model::ids::Pos,
    ) -> Result<Option<fg_model::fleet::LinkRow>> {
        todo!("S-cat")
    }
    pub async fn keeps(&self, _op: Key) -> Result<Vec<Key>> {
        todo!("S-cat")
    }
    /// Allocates or gets the rank of writer `writer` of `t`.
    pub async fn rank(&self, _t: TableId, _writer: &str) -> Result<i64> {
        todo!("S-cat")
    }
    pub async fn rows<R: fg_model::record::Record>(&self, _q: fg_model::record::Query) -> Result<Vec<R>> {
        todo!("S-cat")
    }
    pub async fn put<R: fg_model::record::Record>(&self, _rows: &[R]) -> Result<()> {
        todo!("S-cat")
    }
}

#[cfg(test)]
#[path = "tests/catalog.rs"]
mod tests;
