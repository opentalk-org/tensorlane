//! The catalog over `sqlx`, on SQLite (WAL) or Postgres, with the schema files and row types of
//! `fg-model`. Every statement is written once in SQL both accept (`$n` parameters, `ON CONFLICT`
//! upserts, `RETURNING`) and runs on either pool through `on!`. The head of each table is the
//! visibility point; one transaction advances every head of a round, with its versions, files,
//! coverage and call records, or none of them.

use crate::Ctx;
use crate::reconcile::CatalogEdit;
use crate::records::{Values, bind_values, upsert};
use fg_model::fleet::{Chain, LinkRow, Pack, Run, ValueRow};
use fg_model::ids::{FileId, JobId, Key, TableId};
use fg_model::part::MapKind;
use fg_model::record::{
    Args, Coverage, File, Head, Job, POSTGRES_SCHEMA, Query, Recipe, SQLITE_SCHEMA, Table, TableKind, Time,
    Version, VersionKind,
};
use fg_model::{Error, Result};
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePool, SqlitePoolOptions};
use sqlx::{query, query_as, raw_sql};
use std::str::FromStr;
use std::time::SystemTime;

/// One table's step in a commit round: its head moves from `from` (no head yet: `None`) to `to`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Advance {
    pub table: TableId,
    pub from: Option<u64>,
    pub to: u64,
    /// The Lance version under `to`; `None` when the round wrote no manifest (O-D1).
    pub lance: Option<u64>,
    pub kind: VersionKind,
    /// Rows the version adds.
    pub rows: u64,
    pub job: Option<JobId>,
    pub files: Vec<File>,
    pub coverage: Vec<Coverage>,
}

/// One round's catalog record: table advances and the stateful-call, value, pack and run rows
/// it commits, and the files it retires (each at its table's new version).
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
    /// Catalog changes of the round, each recorded in its table's manifest (`fg.catalog`).
    pub edits: Vec<(TableId, crate::reconcile::CatalogEdit)>,
    /// The edit-log round in the store that holds `edits` (`snapshot::log`): the catalog's
    /// high-water rises past it in this transaction.
    pub logged: Option<u64>,
}

#[derive(Clone, Debug)]
pub(crate) enum Pool {
    Lite(SqlitePool),
    Pg(PgPool),
}

/// Runs `$body` with `$p` bound to the concrete pool: the statements are generic over the backend.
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
}

pub(crate) fn now() -> Time {
    let d = SystemTime::UNIX_EPOCH.elapsed().expect("clock after 1970");
    Time(d.as_micros() as i64)
}

pub(crate) fn i(n: u64) -> i64 {
    i64::try_from(n).expect("catalog numbers fit i64")
}

const COUNTER: &str = "INSERT INTO counters (name, next) VALUES ($1, 1 + $2) ON CONFLICT (name)
    DO UPDATE SET next = counters.next + excluded.next - 1 RETURNING next";
const CURRENT: &str = "removed IS NULL AND defined = (SELECT max(defined) FROM recipes
    WHERE table_id = r.table_id AND column_name = r.column_name)";
const LIVE: &str = "version <= $2 AND (retired IS NULL OR retired > $2)";

impl Catalog {
    /// Opens (or creates) the SQLite catalog at `path`.
    pub async fn open(path: &str) -> Result<Catalog> {
        let opts = SqliteConnectOptions::new().filename(path).create_if_missing(true);
        let opts = opts.journal_mode(SqliteJournalMode::Wal);
        let pool = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await.ctx("catalog")?;
        raw_sql(SQLITE_SCHEMA).execute(&pool).await.ctx("catalog schema")?;
        Ok(Catalog { pool: Pool::Lite(pool) })
    }

    /// `sqlite://<path>` or `postgres://…`; the schema is created when missing.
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
        Ok(Catalog { pool: Pool::Pg(pool) })
    }

    /// A new editable table; names are unique.
    pub async fn create_table(&self, name: &str) -> Result<TableId> {
        if self.table_id(name).await?.is_some() {
            return Err(Error::Invalid(format!("table {name:?} exists")));
        }
        self.insert_table(name, TableKind::Editable).await
    }

    /// Table `name` of `kind`, created when missing; an existing table of another kind is refused.
    pub async fn table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        let sql = "SELECT * FROM tables WHERE name = $1 AND dropped IS NULL";
        match on!(self, p => query_as::<_, Table>(sql).bind(name).fetch_optional(p).await).ctx("catalog")? {
            Some(t) if t.kind == kind => Ok(t.id),
            Some(t) => Err(Error::Invalid(format!("table {name:?} is {:?}, not {kind:?}", t.kind))),
            None => self.insert_table(name, kind).await,
        }
    }

    /// Tables `names` of `kind`, the missing ones created in one transaction.
    pub async fn tables_of(&self, names: &[&str], kind: TableKind) -> Result<Vec<TableId>> {
        let mut ids = vec![];
        for name in names {
            let sql = "SELECT * FROM tables WHERE name = $1 AND dropped IS NULL";
            match on!(self, p => query_as::<_, Table>(sql).bind(name).fetch_optional(p).await)
                .ctx("catalog")?
            {
                Some(t) if t.kind == kind => ids.push(Some(t.id)),
                Some(t) => {
                    return Err(Error::Invalid(format!("table {name:?} is {:?}, not {kind:?}", t.kind)));
                }
                None => ids.push(None),
            }
        }
        let missing: Vec<&str> =
            names.iter().zip(&ids).filter(|(_, id)| id.is_none()).map(|(n, _)| *n).collect();
        if missing.is_empty() {
            return Ok(ids.into_iter().flatten().collect());
        }
        let sql = "INSERT INTO tables (id, name, kind, defined) VALUES ($1, $2, $3, $4)";
        let made: Vec<TableId> = on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            let n = i(missing.len() as u64);
            let (end,) = query_as::<_, (i64,)>(COUNTER).bind("tables").bind(n).fetch_one(&mut *tx).await.ctx("catalog")?;
            let made: Vec<TableId> = (end - n..end).map(|id| TableId(id as u64)).collect();
            for (id, name) in made.iter().zip(&missing) {
                query(sql).bind(*id).bind(*name).bind(kind).bind(now()).execute(&mut *tx).await.ctx("catalog")?;
            }
            tx.commit().await.ctx("catalog")?;
            Ok::<_, Error>(made)
        })?;
        let mut made = made.into_iter();
        Ok(ids.into_iter().map(|id| id.unwrap_or_else(|| made.next().expect("one per missing"))).collect())
    }

    /// A new table row, its id reserved in the same transaction.
    async fn insert_table(&self, name: &str, kind: TableKind) -> Result<TableId> {
        let sql = "INSERT INTO tables (id, name, kind, defined) VALUES ($1, $2, $3, $4)";
        on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            let (end,) = query_as::<_, (i64,)>(COUNTER).bind("tables").bind(1i64).fetch_one(&mut *tx).await.ctx("catalog")?;
            let id = TableId(end as u64 - 1);
            query(sql).bind(id).bind(name).bind(kind).bind(now()).execute(&mut *tx).await.ctx("catalog")?;
            tx.commit().await.ctx("catalog")?;
            Ok(id)
        })
    }

    pub async fn table_id(&self, name: &str) -> Result<Option<TableId>> {
        let sql = "SELECT id FROM tables WHERE name = $1 AND dropped IS NULL";
        let row = on!(self, p => query_as::<_, (TableId,)>(sql).bind(name).fetch_optional(p).await);
        Ok(row.ctx("catalog")?.map(|r| r.0))
    }

    /// The table named `name`, live or dropped, that holds `version`: a name's versions continue
    /// across a drop, so `FOR VERSION AS OF` reads what the name held then.
    pub async fn table_at(&self, name: &str, version: u64) -> Result<Option<TableId>> {
        let sql = "SELECT t.id FROM tables t JOIN versions v ON v.table_id = t.id WHERE t.name = $1 AND v.version = $2";
        let row = on!(self, p => query_as::<_, (TableId,)>(sql).bind(name).bind(version as i64).fetch_optional(p).await);
        Ok(row.ctx("catalog")?.map(|r| r.0))
    }

    /// The first version of new table `t`: after the last of a dropped table of its name.
    pub async fn first_version(&self, t: TableId) -> Result<u64> {
        let sql = "SELECT coalesce(max(v.version), 0) FROM versions v JOIN tables d ON d.id = v.table_id
                   JOIN tables t ON t.name = d.name AND t.id <> d.id WHERE t.id = $1";
        let row = on!(self, p => query_as::<_, (i64,)>(sql).bind(t).fetch_one(p).await);
        Ok(row.ctx("catalog")?.0 as u64 + 1)
    }

    pub async fn tables(&self) -> Result<Vec<Table>> {
        let sql = "SELECT * FROM tables WHERE dropped IS NULL ORDER BY id";
        on!(self, p => query_as(sql).fetch_all(p).await).ctx("catalog")
    }

    pub async fn head(&self, t: TableId) -> Result<Option<u64>> {
        Ok(self.head_row(t).await?.map(|h| h.version))
    }

    /// The head with the Lance version under it (O-D1).
    pub async fn head_row(&self, t: TableId) -> Result<Option<Head>> {
        let sql = "SELECT * FROM heads WHERE table_id = $1";
        on!(self, p => query_as(sql).bind(t).fetch_optional(p).await).ctx("catalog")
    }

    pub async fn versions(&self, t: TableId) -> Result<Vec<Version>> {
        let sql = "SELECT * FROM versions WHERE table_id = $1 ORDER BY version";
        on!(self, p => query_as(sql).bind(t).fetch_all(p).await).ctx("catalog")
    }

    /// Makes `op_key` the current recipe of `column`, reading the columns `args`. Definitions
    /// order strictly, even within one clock tick.
    pub async fn set_recipe(&self, t: TableId, column: &str, op_key: Key, args: &Args) -> Result<()> {
        let sql = "INSERT INTO recipes (table_id, column_name, op_key, job, defined, args, recipe)
            VALUES ($1, $2, $3, NULL, $4, $5, $3) ON CONFLICT (table_id, column_name, op_key)
            DO UPDATE SET defined = excluded.defined, args = excluded.args, removed = NULL";
        let last = "SELECT max(defined) FROM recipes";
        on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            let (last,) = query_as::<_, (Option<i64>,)>(last).fetch_one(&mut *tx).await.ctx("catalog")?;
            let defined = Time(now().0.max(last.map_or(0, |l| l + 1)));
            let q = query(sql).bind(t).bind(column).bind(op_key).bind(defined).bind(args);
            q.execute(&mut *tx).await.ctx("catalog")?;
            tx.commit().await.ctx("catalog")
        })
    }

    /// The current recipe of each computed column: its latest definition, unless removed.
    pub async fn recipes(&self, t: TableId) -> Result<Vec<Recipe>> {
        let sql = format!("SELECT * FROM recipes r WHERE table_id = $1 AND {CURRENT} ORDER BY column_name");
        on!(self, p => query_as(sqlx::AssertSqlSafe(&*sql)).bind(t).fetch_all(p).await).ctx("catalog")
    }

    /// The files of `t` live at `version`, oldest first.
    pub async fn files(&self, t: TableId, version: u64) -> Result<Vec<File>> {
        let sql = format!("SELECT * FROM files WHERE table_id = $1 AND {LIVE} ORDER BY version, id");
        let sql = sqlx::AssertSqlSafe(&*sql);
        on!(self, p => query_as(sql).bind(t).bind(i(version)).fetch_all(p).await).ctx("catalog")
    }

    /// Committed, live cell runs of any table under one of `op_keys`: the runs a cache probe
    /// searches, newest first.
    pub async fn cell_runs(&self, op_keys: &[Key]) -> Result<Vec<File>> {
        let n = op_keys.len();
        if n == 0 {
            return Ok(vec![]);
        }
        let marks: Vec<String> = (1..=n).map(|i| format!("${i}")).collect();
        // A fragment holding 1→N children names its `cache:<op>` run in `extra` (JSON).
        let like: Vec<String> = (n + 1..=2 * n).map(|i| format!("f.extra LIKE ${i}")).collect();
        let pattern =
            |k: &Key| format!("%{}%", serde_json::to_string(&MapKind::Cache(*k)).expect("keys serialize"));
        let sql = format!(
            "SELECT f.* FROM files f JOIN heads h ON h.table_id = f.table_id
            WHERE f.version <= h.version AND (f.retired IS NULL OR f.retired > h.version)
            AND (f.op_key IN ({}) OR {}) ORDER BY f.version DESC, f.id DESC",
            marks.join(", "),
            like.join(" OR ")
        );
        on!(self, p => {
            let q = op_keys.iter().fold(query_as(sqlx::AssertSqlSafe(&*sql)), |q, k| q.bind(*k));
            op_keys.iter().fold(q, |q, k| q.bind(pattern(k))).fetch_all(p).await
        })
        .ctx("catalog")
    }

    pub async fn coverage(&self, t: TableId) -> Result<Vec<Coverage>> {
        let sql = "SELECT * FROM coverage WHERE table_id = $1 ORDER BY fragment, column_name";
        on!(self, p => query_as(sql).bind(t).fetch_all(p).await).ctx("catalog")
    }

    pub async fn put_job(&self, j: &Job) -> Result<()> {
        self.put(std::slice::from_ref(j)).await
    }

    pub async fn job(&self, id: JobId) -> Result<Option<Job>> {
        let sql = "SELECT * FROM jobs WHERE id = $1";
        on!(self, p => query_as(sql).bind(id).fetch_optional(p).await).ctx("catalog")
    }

    /// One transaction: every head moves from its `from`, with the round's rows, or nothing
    /// changes.
    pub async fn commit(&self, round: &RoundRecord) -> Result<()> {
        let committed = now();
        let r = i(round.round);
        on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            crate::reconcile::apply_edits!(tx, &round.edits);
            for a in &round.advances {
                let (to, lance) = (i(a.to), a.lance.map(i));
                let moved = match a.from {
                    None => query_as::<_, (i64,)>(
                        "INSERT INTO heads (table_id, version, lance) VALUES ($1, $2, coalesce($3, 0))
                        ON CONFLICT (table_id) DO NOTHING RETURNING lance",
                    )
                    .bind(a.table)
                    .bind(to)
                    .bind(lance),
                    Some(from) => query_as(
                        "UPDATE heads SET version = $2, lance = coalesce($3, lance)
                        WHERE table_id = $1 AND version = $4 RETURNING lance",
                    )
                    .bind(a.table)
                    .bind(to)
                    .bind(lance)
                    .bind(i(from)),
                };
                let Some((lance,)) = moved.fetch_optional(&mut *tx).await.ctx("catalog")? else {
                    let (t, from) = (a.table.0, a.from);
                    return Err(Error::Failed(format!("table {t}: head is not {from:?}")));
                };
                let sql = "INSERT INTO versions (table_id, version, job, committed, rows, lance, kind, round)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
                let q = query(sql).bind(a.table).bind(to).bind(a.job).bind(committed).bind(i(a.rows));
                q.bind(lance).bind(a.kind).bind(r).execute(&mut *tx).await.ctx("catalog")?;
                for f in &a.files {
                    bind_values!(upsert::<File, _>(), f.values()).execute(&mut *tx).await.ctx("catalog")?;
                }
                for c in &a.coverage {
                    bind_values!(upsert::<Coverage, _>(), c.values()).execute(&mut *tx).await.ctx("catalog")?;
                }
            }
            for (t, f) in &round.retired {
                let Some(a) = round.advances.iter().find(|a| a.table == *t) else {
                    return Err(Error::Invalid(format!("retired file {} of table {} without an advance", f.0, t.0)));
                };
                let q = query("UPDATE files SET retired = $1 WHERE id = $2 AND table_id = $3");
                q.bind(i(a.to)).bind(*f).bind(*t).execute(&mut *tx).await.ctx("catalog")?;
            }
            macro_rules! rows {
                ($($rows:expr => $t:ty),+) => {$(
                    for row in &$rows {
                        bind_values!(upsert::<$t, _>(), row.values()).execute(&mut *tx).await.ctx("catalog")?;
                    }
                )+};
            }
            rows!(round.chains => Chain, round.links => LinkRow, round.values => ValueRow);
            rows!(round.packs => Pack, round.swaps => Run);
            if let Some(n) = round.logged {
                query(crate::snapshot::RAISE).bind("edits").bind(i(n + 1)).execute(&mut *tx).await.ctx("catalog")?;
            }
            tx.commit().await.ctx("catalog")
        })
    }

    /// Fails every queued or running job: its run ended with the process that hosted it.
    pub async fn fail_unfinished(&self) -> Result<()> {
        let sql = "UPDATE jobs SET status = 'failed', finished = $1 WHERE status IN ('queued', 'running')";
        on!(self, p => query(sql).bind(now()).execute(p).await.map(drop)).ctx("catalog")
    }

    /// Reserves the next `n` values of counter `name`, which starts at 1: the reservation is
    /// durable before it returns, so no value is handed out twice.
    pub async fn reserve(&self, name: &str, n: u64) -> Result<std::ops::Range<u64>> {
        let (end,) = on!(self, p => query_as::<_, (i64,)>(COUNTER).bind(name).bind(i(n)).fetch_one(p).await)
            .ctx("catalog")?;
        let end = end as u64;
        Ok(end - n..end)
    }

    /// `reserve` of several counters in one transaction, in the order given.
    pub async fn reserve_many(&self, counters: &[(String, u64)]) -> Result<Vec<std::ops::Range<u64>>> {
        on!(self, p => {
            let mut tx = p.begin().await.ctx("catalog")?;
            let mut out = vec![];
            for (name, n) in counters {
                let (end,) = query_as::<_, (i64,)>(COUNTER).bind(name).bind(i(*n)).fetch_one(&mut *tx).await.ctx("catalog")?;
                out.push(end as u64 - n..end as u64);
            }
            tx.commit().await.ctx("catalog")?;
            Ok(out)
        })
    }

    /// The versions of `t` after `v`, oldest first.
    pub async fn versions_after(&self, t: TableId, v: u64) -> Result<Vec<Version>> {
        let sql = "SELECT * FROM versions WHERE table_id = $1 AND version > $2 ORDER BY version";
        on!(self, p => query_as(sql).bind(t).bind(i(v)).fetch_all(p).await).ctx("catalog")
    }

    /// The row of table `t`.
    pub async fn table_row(&self, t: TableId) -> Result<Table> {
        let q = Query { filter: Some("id = ?".into()), binds: vec![t.0.into()], ..Default::default() };
        self.rows::<Table>(q).await?.pop().ok_or_else(|| Error::NotFound(format!("table {}", t.0)))
    }

    /// The `fg.ops` row of op `key`.
    pub async fn op(&self, key: Key) -> Result<Option<fg_model::fleet::Op>> {
        let sql = "SELECT * FROM ops WHERE op_key = $1";
        on!(self, p => query_as(sql).bind(key).fetch_optional(p).await).ctx("catalog")
    }

    /// The edit renaming table `old` (commit it); the new name must be free.
    pub async fn renamed(&self, old: &str, new: &str) -> Result<(TableId, CatalogEdit)> {
        if self.table_id(new).await?.is_some() {
            return Err(Error::Invalid(format!("table {new:?} exists")));
        }
        let t = self.table_id(old).await?.ok_or_else(|| Error::NotFound(format!("table {old:?}")))?;
        Ok((t, CatalogEdit::Table(Table { name: new.to_owned(), ..self.table_row(t).await? })))
    }

    /// The edit dropping table `name` (commit it): its row stays as a tombstone, so ids and
    /// history remain.
    pub async fn dropped(&self, name: &str) -> Result<(TableId, CatalogEdit)> {
        let t = self.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))?;
        Ok((t, CatalogEdit::Table(Table { dropped: Some(now()), ..self.table_row(t).await? })))
    }

    /// Drops coverage of `column` (its recipe changed or the column was dropped).
    pub async fn drop_coverage(&self, t: TableId, column: &str) -> Result<()> {
        let sql = "DELETE FROM coverage WHERE table_id = $1 AND column_name = $2";
        on!(self, p => query(sql).bind(t).bind(column).execute(p).await.map(drop)).ctx("catalog")
    }
}

/// `FileId`s as written in coverage rows.
pub fn file_list(files: &[FileId]) -> String {
    let names = files.iter().map(|f| format!("f{}", f.0));
    names.collect::<Vec<_>>().join(",")
}

#[cfg(test)]
#[path = "tests/catalog.rs"]
mod tests;
