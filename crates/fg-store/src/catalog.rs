//! Catalog over `sqlx` (SQLite WAL or Postgres) using portable SQL via `on!`.

use crate::Ctx;
use crate::records::{Values, bind_values, upsert};
use fg_model::fleet::{Chain, LinkRow, Pack, Run, ValueRow, Worker};
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::part::MapKind;
use fg_model::record::{
    Args, Coverage, File, Head, Job, POSTGRES_SCHEMA, Recipe, SQLITE_SCHEMA, Table, TableKind, Time, Version,
    VersionKind,
};
use fg_model::{Error, Result};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions, SqliteSynchronous,
};
use sqlx::{query, query_as, raw_sql};
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;
use std::time::SystemTime;

/// One table's step in a commit round: head moves from `from` to `to`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Advance {
    pub table: TableId,
    pub from: Option<u64>,
    pub to: u64,
    pub lance: Option<u64>,
    pub kind: VersionKind,
    pub rows: u64,
    pub job: Option<JobId>,
    pub files: Vec<File>,
    pub coverage: Vec<Coverage>,
}

/// One round's catalog record: table advances, call/value/pack/run/worker rows, and retirements.
#[derive(Clone, Debug, Default)]
pub struct RoundRecord {
    pub round: u64,
    pub advances: Vec<Advance>,
    pub chains: Vec<Chain>,
    pub links: Vec<LinkRow>,
    pub values: Vec<ValueRow>,
    pub packs: Vec<Pack>,
    pub swaps: Vec<Run>,
    pub retired: Vec<(TableId, FileId)>,
    pub edits: Vec<(TableId, crate::reconcile::CatalogEdit)>,
    pub logged: Option<u64>,
    pub counters: Vec<(String, u64)>,
    pub workers: Vec<Worker>,
    pub coverage: Vec<Coverage>,
}

#[derive(Clone, Debug)]
pub(crate) enum Pool {
    Lite(SqlitePool),
    Pg(PgPool),
}

macro_rules! on {
    ($cat:expr, $p:ident => $body:expr) => {
        match &$cat.pool {
            $crate::catalog::Pool::Lite($p) => $body,
            $crate::catalog::Pool::Pg($p) => $body,
        }
    };
}
pub(crate) use on;

#[derive(Clone, Debug)]
pub struct Catalog {
    pub(crate) pool: Pool,
    pub(crate) name: Arc<str>,
    pub(crate) seen: Arc<tokio::sync::Mutex<Option<crate::snapshot::Seen>>>,
}

pub(crate) fn now() -> Time {
    Time(SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970").as_micros() as i64)
}

pub(crate) fn i(n: u64) -> i64 {
    i64::try_from(n).expect("catalog numbers fit i64")
}

pub(crate) const COUNTER: &str = "INSERT INTO counters (name, next) VALUES ($1, 1 + $2) ON CONFLICT (name)
    DO UPDATE SET next = counters.next + excluded.next - 1 RETURNING next";
const RAISE: &str = "INSERT INTO counters (name, next) VALUES ($1, $2) ON CONFLICT (name)
    DO UPDATE SET next = CASE WHEN excluded.next > counters.next THEN excluded.next ELSE counters.next END";
const CURRENT: &str = "removed IS NULL AND defined = (SELECT max(defined) FROM recipes
    WHERE table_id = r.table_id AND column_name = r.column_name)";
const ADDED: [(&str, &str); 3] = [("writers", "ir"), ("writers", "bundle"), ("links", "state_at")];
const INS_HEAD: &str = "INSERT INTO heads (table_id, version, lance) VALUES ($1, $2, coalesce($3, 0))
    ON CONFLICT (table_id) DO NOTHING RETURNING lance";
const UPD_HEAD: &str = "UPDATE heads SET version = $2, lance = coalesce($3, lance)
    WHERE table_id = $1 AND version = $4 RETURNING lance";

impl Catalog {
    pub async fn open(path: &str) -> Result<Catalog> {
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .pragma("wal_autocheckpoint", "8000");
        let name = format!("catalog {path}");
        let pool = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await.ctx(&name)?;
        let mut db = pool.acquire().await.ctx(&name)?; // one connection: none reads a stale schema
        raw_sql(SQLITE_SCHEMA).execute(&mut *db).await.ctx("catalog schema")?;
        for (t, c) in ADDED {
            let has = query("SELECT 1 FROM pragma_table_info($1) WHERE name = $2").bind(t).bind(c);
            if has.fetch_optional(&mut *db).await.ctx("catalog schema")?.is_none() {
                let add = format!("ALTER TABLE {t} ADD COLUMN {c} TEXT");
                raw_sql(sqlx::AssertSqlSafe(add)).execute(&mut *db).await.ctx("catalog schema")?;
            }
        }
        Ok(Catalog { pool: Pool::Lite(pool), name: name.into(), seen: Default::default() })
    }

    pub async fn connect(url: &str) -> Result<Catalog> {
        if let Some(path) = url.strip_prefix("sqlite://") {
            return Catalog::open(path).await;
        }
        if !url.starts_with("postgres://") && !url.starts_with("postgresql://") {
            return Err(Error::Invalid(format!("catalog url {url:?}: want sqlite:// or postgres://")));
        }
        let opts = PgConnectOptions::from_str(url).ctx("catalog url")?;
        let pool = PgPoolOptions::new().max_connections(16).connect_with(opts).await.ctx("catalog")?;
        raw_sql(POSTGRES_SCHEMA).execute(&pool).await.ctx("catalog schema")?;
        for (t, c) in ADDED {
            let add = format!("ALTER TABLE {t} ADD COLUMN IF NOT EXISTS {c} TEXT");
            raw_sql(sqlx::AssertSqlSafe(add)).execute(&pool).await.ctx("catalog schema")?;
        }
        Ok(Catalog { pool: Pool::Pg(pool), name: "catalog".into(), seen: Default::default() })
    }

    pub async fn create_table(&self, name: &str) -> Result<TableId> {
        if self.table_id(name).await?.is_some() {
            return Err(Error::Invalid(format!("table {name:?} exists")));
        }
        Ok(self.tables_of(&[name], TableKind::Editable, 0).await?[0].0)
    }

    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        Ok(self.tables_of(&[name], kind, 0).await?[0].0)
    }

    pub async fn table_id(&self, name: &str) -> Result<Option<TableId>> {
        let sql = "SELECT id FROM tables WHERE name = $1 AND dropped IS NULL";
        let row = on!(self, p => query_as::<_, (TableId,)>(sql).bind(name).fetch_optional(p).await);
        Ok(row.ctx(&self.name)?.map(|r| r.0))
    }

    /// Table named `name` (live or dropped) holding `version`.
    pub async fn table_at(&self, name: &str, version: u64) -> Result<Option<TableId>> {
        let sql = "SELECT t.id FROM tables t JOIN versions v ON v.table_id = t.id WHERE t.name = $1 AND v.version = $2";
        let row = on!(self, p => query_as::<_, (TableId,)>(sql).bind(name).bind(version as i64).fetch_optional(p).await);
        Ok(row.ctx(&self.name)?.map(|r| r.0))
    }

    /// First version of new table `t`: after the last of any dropped table of its name.
    pub async fn first_version(&self, t: TableId) -> Result<u64> {
        let sql = "SELECT coalesce(max(v.version), 0) FROM versions v JOIN tables d ON d.id = v.table_id
                   JOIN tables t ON t.name = d.name AND t.id <> d.id WHERE t.id = $1";
        let row = on!(self, p => query_as::<_, (i64,)>(sql).bind(t).fetch_one(p).await);
        Ok(row.ctx(&self.name)?.0 as u64 + 1)
    }

    /// `first_version` of table `t` named `name`, whose row is not in the catalog yet.
    pub async fn first_version_named(&self, t: TableId, name: &str) -> Result<u64> {
        let sql = "SELECT coalesce(max(v.version), 0) FROM versions v JOIN tables d ON d.id = v.table_id
                   WHERE d.name = $1 AND d.id <> $2";
        let row = on!(self, p => query_as::<_, (i64,)>(sql).bind(name).bind(t).fetch_one(p).await);
        Ok(row.ctx(&self.name)?.0 as u64 + 1)
    }

    pub async fn tables(&self) -> Result<Vec<Table>> {
        let sql = "SELECT * FROM tables WHERE dropped IS NULL ORDER BY id";
        on!(self, p => query_as(sql).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn head(&self, t: TableId) -> Result<Option<u64>> {
        Ok(self.head_row(t).await?.map(|h| h.version))
    }

    pub async fn head_row(&self, t: TableId) -> Result<Option<Head>> {
        let sql = "SELECT * FROM heads WHERE table_id = $1";
        on!(self, p => query_as(sql).bind(t).fetch_optional(p).await).ctx(&self.name)
    }

    pub async fn versions(&self, t: TableId) -> Result<Vec<Version>> {
        let sql = "SELECT * FROM versions WHERE table_id = $1 ORDER BY version";
        on!(self, p => query_as(sql).bind(t).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn set_recipe(&self, t: TableId, column: &str, op_key: Key, args: &Args) -> Result<()> {
        let sql = "INSERT INTO recipes (table_id, column_name, op_key, job, defined, args, recipe)
            VALUES ($1, $2, $3, NULL, $4, $5, $3) ON CONFLICT (table_id, column_name, op_key)
            DO UPDATE SET defined = excluded.defined, args = excluded.args, removed = NULL";
        on!(self, p => {
            let mut tx = p.begin().await.ctx(&self.name)?;
            let (last,) = query_as::<_, (Option<i64>,)>("SELECT max(defined) FROM recipes")
                .fetch_one(&mut *tx).await.ctx(&self.name)?;
            let defined = Time(now().0.max(last.map_or(0, |l| l + 1)));
            query(sql).bind(t).bind(column).bind(op_key).bind(defined).bind(args)
                .execute(&mut *tx).await.ctx(&self.name)?;
            tx.commit().await.ctx(&self.name)
        })
    }

    pub async fn recipes(&self, t: TableId) -> Result<Vec<Recipe>> {
        let sql = format!("SELECT * FROM recipes r WHERE table_id = $1 AND {CURRENT} ORDER BY column_name");
        on!(self, p => query_as(sqlx::AssertSqlSafe(&*sql)).bind(t).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn files(&self, t: TableId, version: u64) -> Result<Vec<File>> {
        let sql = match self.head(t).await? == Some(version) {
            true => {
                "SELECT * FROM files WHERE table_id = $1 AND version <= $2 AND retired IS NULL
                ORDER BY version, id"
            }
            false => {
                "SELECT * FROM files WHERE table_id = $1 AND version <= $2 AND retired IS NULL
                UNION ALL SELECT * FROM files WHERE table_id = $1 AND version <= $2 AND retired > $2
                ORDER BY version, id"
            }
        };
        on!(self, p => query_as(sql).bind(t).bind(i(version)).fetch_all(p).await).ctx(&self.name)
    }

    /// Live computed cell runs (column_name IS NOT NULL) matching `op_key` via `files_op_key`.
    pub async fn column_cell_runs(&self, op_key: Key) -> Result<Vec<File>> {
        let sql = "SELECT f.* FROM files f JOIN heads h ON h.table_id = f.table_id
            WHERE f.op_key = $1 AND f.column_name IS NOT NULL
            AND f.version <= h.version AND (f.retired IS NULL OR f.retired > h.version)
            ORDER BY f.version DESC, f.id DESC";
        on!(self, p => query_as(sql).bind(op_key).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn cell_runs(&self, op_keys: &[Key]) -> Result<Vec<File>> {
        let n = op_keys.len();
        if n == 0 {
            return Ok(vec![]);
        }
        let marks = (1..=n).map(|i| format!("${i}")).collect::<Vec<_>>().join(", ");
        // A fragment holding 1→N children names its `cache:<op>` run in `extra` (JSON).
        let like = (n + 1..=2 * n).map(|i| format!("f.extra LIKE ${i}")).collect::<Vec<_>>().join(" OR ");
        let pat =
            |k: &Key| format!("%{}%", serde_json::to_string(&MapKind::Cache(*k)).expect("keys serialize"));
        let sql = format!(
            "SELECT f.* FROM files f JOIN heads h ON h.table_id = f.table_id
            WHERE f.version <= h.version AND (f.retired IS NULL OR f.retired > h.version)
            AND (f.op_key IN ({marks}) OR {like}) ORDER BY f.version DESC, f.id DESC"
        );
        on!(self, p => {
            let q = op_keys.iter().fold(query_as(sqlx::AssertSqlSafe(&*sql)), |q, k| q.bind(*k));
            op_keys.iter().fold(q, |q, k| q.bind(pat(k))).fetch_all(p).await
        })
        .ctx(&self.name)
    }

    pub async fn coverage(&self, t: TableId) -> Result<Vec<Coverage>> {
        let sql = "SELECT * FROM coverage WHERE table_id = $1 ORDER BY fragment, column_name";
        on!(self, p => query_as(sql).bind(t).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn job(&self, id: JobId) -> Result<Option<Job>> {
        on!(self, p => query_as("SELECT * FROM jobs WHERE id = $1").bind(id).fetch_optional(p).await)
            .ctx(&self.name)
    }

    /// One transaction: every head moves from its `from`, with the round's rows, or nothing changes.
    pub async fn commit(&self, round: &RoundRecord) -> Result<()> {
        let (committed, r) = (now(), i(round.round));
        on!(self, p => {
            let mut tx = p.begin().await.ctx(&self.name)?;
            macro_rules! rows {
                ($($rows:expr => $t:ty),+) => {$(
                    for row in &$rows {
                        bind_values!(upsert::<$t, _>(), row.values()).execute(&mut *tx).await.ctx(&self.name)?;
                    }
                )+};
            }
            crate::reconcile::apply_edits!(tx, &round.edits);
            for (name, next) in &round.counters {
                query(RAISE).bind(name).bind(i(*next)).execute(&mut *tx).await.ctx(&self.name)?;
            }
            for a in &round.advances {
                let (to, lance) = (i(a.to), a.lance.map(i));
                let moved = match a.from {
                    None => query_as::<_, (i64,)>(INS_HEAD).bind(a.table).bind(to).bind(lance),
                    Some(from) => query_as(UPD_HEAD).bind(a.table).bind(to).bind(lance).bind(i(from)),
                };
                let Some((lance,)) = moved.fetch_optional(&mut *tx).await.ctx(&self.name)? else {
                    return Err(Error::Failed(format!("table {}: head is not {:?}", a.table.0, a.from)));
                };
                let sql = "INSERT INTO versions (table_id, version, job, committed, rows, lance, kind, round)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
                let q = query(sql).bind(a.table).bind(to).bind(a.job).bind(committed).bind(i(a.rows));
                q.bind(lance).bind(a.kind).bind(r).execute(&mut *tx).await.ctx(&self.name)?;
                rows!(a.files => File, a.coverage => Coverage);
            }
            for (t, f) in &round.retired {
                let Some(a) = round.advances.iter().find(|a| a.table == *t) else {
                    return Err(Error::Invalid(format!("retired file {} of table {} without an advance", f.0, t.0)));
                };
                let q = query("UPDATE files SET retired = $1 WHERE id = $2 AND table_id = $3");
                q.bind(i(a.to)).bind(*f).bind(*t).execute(&mut *tx).await.ctx(&self.name)?;
            }
            rows!(round.chains => Chain, round.links => LinkRow, round.values => ValueRow);
            rows!(round.packs => Pack, round.swaps => Run, round.workers => Worker, round.coverage => Coverage);
            if let Some(n) = round.logged {
                query(crate::snapshot::RAISE).bind("edits").bind(i(n + 1)).execute(&mut *tx).await.ctx(&self.name)?;
            }
            tx.commit().await.ctx(&self.name)
        })
    }

    pub async fn fail_unfinished(&self) -> Result<()> {
        let sql = "UPDATE jobs SET status = 'failed', finished = $1 WHERE status IN ('queued', 'running')";
        on!(self, p => query(sql).bind(now()).execute(p).await.map(drop)).ctx(&self.name)
    }

    pub async fn reserve(&self, name: &str, n: u64) -> Result<Range<u64>> {
        Ok(self.reserve_many(&[(name.into(), n)]).await?.remove(0))
    }

    pub async fn reserve_many(&self, counters: &[(String, u64)]) -> Result<Vec<Range<u64>>> {
        on!(self, p => {
            let mut tx = p.begin().await.ctx(&self.name)?;
            let mut out = vec![];
            for (name, n) in counters {
                let (end,) = query_as::<_, (i64,)>(COUNTER).bind(name).bind(i(*n))
                    .fetch_one(&mut *tx).await.ctx(&self.name)?;
                out.push(end as u64 - n..end as u64);
            }
            tx.commit().await.ctx(&self.name)?;
            Ok(out)
        })
    }

    pub async fn versions_after(&self, t: TableId, v: u64) -> Result<Vec<Version>> {
        let sql = "SELECT * FROM versions WHERE table_id = $1 AND version > $2 ORDER BY version";
        on!(self, p => query_as(sql).bind(t).bind(i(v)).fetch_all(p).await).ctx(&self.name)
    }

    pub async fn drop_coverage(&self, t: TableId, column: &str) -> Result<()> {
        let sql = "DELETE FROM coverage WHERE table_id = $1 AND column_name = $2";
        on!(self, p => query(sql).bind(t).bind(column).execute(p).await.map(drop)).ctx(&self.name)
    }

    pub async fn set_tag(&self, tag: &str, job: JobId) -> Result<()> {
        let sql = "INSERT INTO tags (tag, job) VALUES ($1, $2)
            ON CONFLICT (tag) DO UPDATE SET job = excluded.job";
        on!(self, p => query(sql).bind(tag).bind(job).execute(p).await.map(drop)).ctx(&self.name)
    }

    pub async fn tag_job(&self, tag: &str) -> Result<Option<JobId>> {
        let sql = "SELECT job FROM tags WHERE tag = $1";
        let row = on!(self, p => query_as::<_, (JobId,)>(sql).bind(tag).fetch_optional(p).await);
        Ok(row.ctx(&self.name)?.map(|r| r.0))
    }

    async fn ensure_derivations(&self) -> Result<()> {
        let ddl = "CREATE TABLE IF NOT EXISTS derivations (
            derivation_key TEXT PRIMARY KEY, table_name TEXT NOT NULL, project TEXT NOT NULL)";
        on!(self, p => query(ddl).execute(p).await.map(drop)).ctx(&self.name)
    }

    pub async fn lookup_derivation(&self, dk: &str) -> Result<Option<String>> {
        self.ensure_derivations().await?;
        let sql = "SELECT table_name FROM derivations WHERE derivation_key = $1";
        let row = on!(self, p => query_as::<_, (String,)>(sql).bind(dk).fetch_optional(p).await);
        Ok(row.ctx(&self.name)?.map(|r| r.0))
    }

    pub async fn record_derivation(&self, dk: &str, table_name: &str, project: &str) -> Result<()> {
        self.ensure_derivations().await?;
        let sql = "INSERT INTO derivations (derivation_key, table_name, project) VALUES ($1, $2, $3)
            ON CONFLICT (derivation_key) DO UPDATE SET table_name = excluded.table_name, project = excluded.project
            WHERE NOT EXISTS (SELECT 1 FROM tables WHERE name = derivations.table_name AND dropped IS NULL)";
        on!(self, p => query(sql).bind(dk).bind(table_name).bind(project).execute(p).await.map(drop))
            .ctx(&self.name)
    }

    pub async fn all_derivations(&self) -> Result<Vec<(String, String)>> {
        self.ensure_derivations().await?;
        let sql = "SELECT derivation_key, table_name FROM derivations";
        on!(self, p => query_as::<_, (String, String)>(sql).fetch_all(p).await).ctx(&self.name)
    }
}

#[cfg(test)]
#[path = "tests/catalog.rs"]
mod tests;
