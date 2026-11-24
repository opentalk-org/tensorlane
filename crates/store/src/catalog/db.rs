use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use fg_core::{Error, Result};
use sqlx::any::{AnyPoolOptions, AnyRow};
use sqlx::{AnyPool, Row};

use crate::catalog::records::{
    CallRow, Identity, JobRow, OpRow, RecipeRow, SourceRow, TableRow, ViewRow, WorkerRow, Writer,
    WriterCode,
};
use crate::catalog::schema::MIGRATIONS;

pub fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

/// The catalog of one project. Every query is scoped to that project: the project is the
/// tenancy boundary (design §6).
#[derive(Clone)]
pub struct Catalog {
    pool: AnyPool,
    project: String,
    sqlite: bool,
    /// The graphs of jobs read so far, by job: a job's graph never changes once submitted,
    /// so each one is fetched from the database once per process.
    graphs: Arc<Mutex<HashMap<String, Arc<str>>>>,
}

fn err(e: sqlx::Error) -> Error {
    Error::catalog(e)
}

/// Job ids per query that fetches graphs.
const GRAPHS_PER_QUERY: usize = 100;

/// Connections to a database server per process: every project's catalog in this process
/// shares one bounded pool per URL (projects are rows, not connections).
const SERVER_CONNECTIONS: u32 = 16;

/// The pool of this process for a database server URL. Only the coordinator and node
/// runtimes open server catalogs; each runs one tokio runtime, which the pool's connections
/// belong to.
fn server_pool(url: &str) -> Result<AnyPool> {
    static POOLS: OnceLock<Mutex<HashMap<String, AnyPool>>> = OnceLock::new();
    let mut pools = POOLS.get_or_init(Mutex::default).lock().unwrap();
    if let Some(p) = pools.get(url) {
        return Ok(p.clone());
    }
    let pool = AnyPoolOptions::new()
        .max_connections(SERVER_CONNECTIONS)
        .connect_lazy(url)
        .map_err(err)?;
    pools.insert(url.to_string(), pool.clone());
    Ok(pool)
}

impl Catalog {
    /// `url`: `sqlite://<path>` (created if missing) or `postgres://…`.
    pub async fn open(url: &str, project: &str, store: &str) -> Result<Catalog> {
        sqlx::any::install_default_drivers();
        let url = if url.starts_with("sqlite:") && !url.contains('?') {
            format!("{url}?mode=rwc")
        } else {
            url.to_string()
        };
        let pool = if url.starts_with("sqlite:") {
            AnyPoolOptions::new()
                .max_connections(1)
                .connect(&url)
                .await
                .map_err(err)?
        } else {
            server_pool(&url)?
        };
        if url.starts_with("sqlite:") {
            sqlx::query("PRAGMA journal_mode=WAL")
                .execute(&pool)
                .await
                .map_err(err)?;
            sqlx::query("PRAGMA busy_timeout=10000")
                .execute(&pool)
                .await
                .map_err(err)?;
        }
        // One round trip: a remote database answers each statement after a full RTT.
        sqlx::raw_sql(sqlx::AssertSqlSafe(MIGRATIONS.join(";\n")))
            .execute(&pool)
            .await
            .map_err(err)?;
        let cat = Catalog {
            pool,
            project: project.to_string(),
            sqlite: url.starts_with("sqlite:"),
            graphs: Arc::default(),
        };
        sqlx::query("INSERT INTO projects (name, store, created) VALUES ($1, $2, $3) ON CONFLICT (name) DO NOTHING")
            .bind(project)
            .bind(store)
            .bind(now_micros())
            .execute(&cat.pool)
            .await
            .map_err(err)?;
        Ok(cat)
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    /// When the project's catalog was first opened (`fg.projects.created`).
    pub async fn created(&self) -> Result<i64> {
        sqlx::query("SELECT created FROM projects WHERE name = $1")
            .bind(&self.project)
            .fetch_one(&self.pool)
            .await
            .map_err(err)?
            .try_get(0)
            .map_err(err)
    }

    /// Move SQLite's write-ahead log into the database file and empty it, so the file holds
    /// each page once instead of every version written since the last checkpoint.
    pub async fn checkpoint(&self) -> Result<()> {
        if self.sqlite {
            sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                .execute(&self.pool)
                .await
                .map_err(err)?;
        }
        Ok(())
    }

    /// The next number of a project-wide sequence (`commit`: the one commit sequence).
    pub async fn next(&self, counter: &str) -> Result<i64> {
        sqlx::query("INSERT INTO counters (project, name, value) VALUES ($1, $2, 0) ON CONFLICT (project, name) DO NOTHING")
            .bind(&self.project)
            .bind(counter)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        let row = sqlx::query("UPDATE counters SET value = value + 1 WHERE project = $1 AND name = $2 RETURNING value")
            .bind(&self.project)
            .bind(counter)
            .fetch_one(&self.pool)
            .await
            .map_err(err)?;
        row.try_get::<i64, _>(0).map_err(err)
    }

    // ── tables and versions ────────────────────────────────────────────────────

    pub async fn ensure_table(&self, name: &str, kind: &str) -> Result<()> {
        sqlx::query("INSERT INTO tables (project, name, kind, next_pos, created) VALUES ($1, $2, $3, 0, $4) ON CONFLICT (project, name) DO UPDATE SET kind = excluded.kind")
            .bind(&self.project)
            .bind(name)
            .bind(kind)
            .bind(now_micros())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    pub async fn table(&self, name: &str) -> Result<Option<TableRow>> {
        let row =
            sqlx::query("SELECT name, kind, next_pos FROM tables WHERE project = $1 AND name = $2")
                .bind(&self.project)
                .bind(name)
                .fetch_optional(&self.pool)
                .await
                .map_err(err)?;
        row.map(|r| {
            Ok(TableRow {
                name: r.try_get(0).map_err(err)?,
                kind: r.try_get(1).map_err(err)?,
                next_pos: r.try_get(2).map_err(err)?,
            })
        })
        .transpose()
    }

    pub async fn tables(&self) -> Result<Vec<TableRow>> {
        let rows =
            sqlx::query("SELECT name, kind, next_pos FROM tables WHERE project = $1 ORDER BY name")
                .bind(&self.project)
                .fetch_all(&self.pool)
                .await
                .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok(TableRow {
                    name: r.try_get(0).map_err(err)?,
                    kind: r.try_get(1).map_err(err)?,
                    next_pos: r.try_get(2).map_err(err)?,
                })
            })
            .collect()
    }

    // ── store roots (`p.table(store=)`) ──────────────────────────────────────────

    /// Every other store root the project has used (URI → store_id), kept after its
    /// datasets moved away, so `fg gc` finds what they hold.
    pub async fn stores(&self) -> Result<Vec<(String, String)>> {
        let rows = sqlx::query("SELECT uri, store_id FROM stores WHERE project = $1 ORDER BY uri")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
            .collect()
    }

    pub async fn record_store(&self, uri: &str, store_id: &str) -> Result<()> {
        sqlx::query("INSERT INTO stores (project, uri, store_id) VALUES ($1, $2, $3) ON CONFLICT (project, uri) DO NOTHING")
            .bind(&self.project)
            .bind(uri)
            .bind(store_id)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Datasets (tables and `cache:<op>`) in another store root: name → its URI.
    pub async fn locations(&self) -> Result<BTreeMap<String, String>> {
        let rows = sqlx::query("SELECT name, store FROM locations WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
            .collect()
    }

    /// The tables whose files and blobs machines keep in their disk cache (`disk_cache=`).
    pub async fn disk_cached(&self) -> Result<BTreeSet<String>> {
        let rows = sqlx::query("SELECT name FROM disk_cached WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter().map(|r| r.try_get(0).map_err(err)).collect()
    }

    pub async fn set_disk_cached(&self, name: &str, kept: bool) -> Result<()> {
        match kept {
            true => sqlx::query("INSERT INTO disk_cached (project, name) VALUES ($1, $2) ON CONFLICT (project, name) DO NOTHING")
                .bind(&self.project)
                .bind(name),
            false => sqlx::query("DELETE FROM disk_cached WHERE project = $1 AND name = $2")
                .bind(&self.project)
                .bind(name),
        }
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    /// Keep `name` in the store root at `uri`; `None`: in the project's store.
    pub async fn set_location(&self, name: &str, uri: Option<&str>) -> Result<()> {
        match uri {
            Some(u) => sqlx::query("INSERT INTO locations (project, name, store) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET store = excluded.store")
                .bind(&self.project)
                .bind(name)
                .bind(u),
            None => sqlx::query("DELETE FROM locations WHERE project = $1 AND name = $2")
                .bind(&self.project)
                .bind(name),
        }
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    /// Reserve `n` append positions of an editable table; returns the first.
    pub async fn reserve_positions(&self, table: &str, n: i64) -> Result<i64> {
        let row = sqlx::query("UPDATE tables SET next_pos = next_pos + $3 WHERE project = $1 AND name = $2 RETURNING next_pos")
            .bind(&self.project)
            .bind(table)
            .bind(n)
            .fetch_one(&self.pool)
            .await
            .map_err(err)?;
        Ok(row.try_get::<i64, _>(0).map_err(err)? - n)
    }

    /// Record a durable commit; returns its number in the commit sequence.
    /// `columns`: `Some` when the commit wrote only these computed columns' cells.
    pub async fn record_commit(
        &self,
        table: &str,
        lance_version: u64,
        job: Option<&str>,
        rows: u64,
        columns: Option<&[String]>,
    ) -> Result<i64> {
        let seq = self.next("commit").await?;
        let columns = columns.map(|c| serde_json::to_string(c).unwrap_or_default());
        sqlx::query("INSERT INTO table_versions (project, tbl, seq, lance_version, job, rows, time, columns) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
            .bind(&self.project)
            .bind(table)
            .bind(seq)
            .bind(lance_version as i64)
            .bind(job)
            .bind(rows as i64)
            .bind(now_micros())
            .bind(columns)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(seq)
    }

    /// The job of each recorded commit of `table` with a Lance version in `after..=upto`
    /// (`None`: an edit).
    pub async fn version_jobs(
        &self,
        table: &str,
        after: u64,
        upto: u64,
    ) -> Result<BTreeMap<u64, Option<String>>> {
        let rows = sqlx::query(
            "SELECT lance_version, job FROM table_versions WHERE project = $1 AND tbl = $2 \
             AND lance_version > $3 AND lance_version <= $4",
        )
        .bind(&self.project)
        .bind(table)
        .bind(after as i64)
        .bind(upto as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter()
            .map(|r| {
                let v: i64 = r.try_get(0).map_err(err)?;
                Ok((v as u64, r.try_get(1).map_err(err)?))
            })
            .collect()
    }

    /// The Lance version (and its timestamp) at which every row of `table` held current cells
    /// of the listed columns signed `sig` (see `fg_node::execution` table stage, design §7).
    pub async fn current_cells(&self, table: &str, sig: &str) -> Result<Option<(u64, i64)>> {
        let row = sqlx::query(
            "SELECT lance_version, stamp FROM current_cells WHERE project = $1 AND tbl = $2 AND sig = $3",
        )
        .bind(&self.project)
        .bind(table)
        .bind(sig)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.map(|r| {
            let v: i64 = r.try_get(0).map_err(err)?;
            Ok((v as u64, r.try_get(1).map_err(err)?))
        })
        .transpose()
    }

    pub async fn set_current_cells(
        &self,
        table: &str,
        sig: &str,
        lance_version: u64,
        stamp: i64,
    ) -> Result<()> {
        sqlx::query("INSERT INTO current_cells (project, tbl, sig, lance_version, stamp) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (project, tbl, sig) DO UPDATE SET lance_version = excluded.lance_version, stamp = excluded.stamp")
            .bind(&self.project)
            .bind(table)
            .bind(sig)
            .bind(lance_version as i64)
            .bind(stamp)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// How many commits of `table`'s Lance version `lance_version` are recorded.
    pub async fn commits_of(&self, table: &str, lance_version: u64) -> Result<u64> {
        let row = sqlx::query(
            "SELECT COUNT(*) FROM table_versions WHERE project = $1 AND tbl = $2 AND lance_version = $3",
        )
        .bind(&self.project)
        .bind(table)
        .bind(lance_version as i64)
        .fetch_one(&self.pool)
        .await
        .map_err(err)?;
        Ok(row.try_get::<i64, _>(0).map_err(err)? as u64)
    }

    /// The project's partition count, fixed when the project is created (design §7):
    /// `requested` (default 1024) the first time; a different one later is refused.
    pub async fn partitions(&self, requested: Option<u32>) -> Result<u32> {
        let row =
            sqlx::query("SELECT value FROM counters WHERE project = $1 AND name = 'partitions'")
                .bind(&self.project)
                .fetch_optional(&self.pool)
                .await
                .map_err(err)?;
        if let Some(r) = row {
            let have = r.try_get::<i64, _>(0).map_err(err)? as u32;
            if let Some(want) = requested
                && want != have
            {
                return Err(Error::Definition(format!(
                    "project {:?} has {have} partitions; the partition count is fixed when a project is created (asked for {want})",
                    self.project
                )));
            }
            return Ok(have);
        }
        let want = requested.unwrap_or(1024);
        if !want.is_power_of_two() || want > fg_core::PART_SPACE {
            return Err(Error::Definition(format!(
                "partition count {want} must be a power of two up to {}",
                fg_core::PART_SPACE
            )));
        }
        sqlx::query("INSERT INTO counters (project, name, value) VALUES ($1, 'partitions', $2) ON CONFLICT (project, name) DO NOTHING")
            .bind(&self.project)
            .bind(want as i64)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Box::pin(self.partitions(Some(want))).await
    }

    /// Record a partition lease (`status`: running, done, failed, moved, requeued).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_lease(
        &self,
        job: &str,
        generation: u64,
        lo: u32,
        hi: u32,
        node: &str,
        status: &str,
    ) -> Result<()> {
        let finished = (status != "running").then(now_micros);
        sqlx::query("INSERT INTO leases (project, job, generation, lo, hi, node, status, started, finished) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (project, generation) DO UPDATE SET status = excluded.status, finished = excluded.finished")
            .bind(&self.project)
            .bind(job)
            .bind(generation as i64)
            .bind(lo as i64)
            .bind(hi as i64)
            .bind(node)
            .bind(status)
            .bind(now_micros())
            .bind(finished)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Record a registered commit log: the coordinator's log index, the only way readers
    /// find logs. Entries written under a stale lease count as rejected; nothing applies them,
    /// so a log with no applied entry is not indexed.
    pub async fn record_log(
        &self,
        path: &str,
        node: &str,
        applied: usize,
        rejected: usize,
    ) -> Result<()> {
        if applied == 0 {
            return Ok(());
        }
        sqlx::query("INSERT INTO logs (project, path, node, applied, rejected, time) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (project, path) DO NOTHING")
            .bind(&self.project)
            .bind(path)
            .bind(node)
            .bind(applied as i64)
            .bind(rejected as i64)
            .bind(now_micros())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Registered commit logs: `(path, node, applied entries, rejected entries)`.
    pub async fn logs(&self) -> Result<Vec<(String, String, i64, i64)>> {
        let rows = sqlx::query(
            "SELECT path, node, applied, rejected FROM logs WHERE project = $1 ORDER BY time",
        )
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get(0).map_err(err)?,
                    r.try_get(1).map_err(err)?,
                    r.try_get(2).map_err(err)?,
                    r.try_get(3).map_err(err)?,
                ))
            })
            .collect()
    }

    /// The newest registered commit log of each node.
    pub async fn last_logs(&self) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT MAX(path) FROM logs WHERE project = $1 GROUP BY node")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| r.try_get::<String, _>(0).map_err(err))
            .collect()
    }

    /// A job's partition leases: `(generation, lo, hi, status)`.
    pub async fn leases(&self, job: &str) -> Result<Vec<(u64, u32, u32, String)>> {
        let rows = sqlx::query(
            "SELECT generation, lo, hi, status FROM leases WHERE project = $1 AND job = $2",
        )
        .bind(&self.project)
        .bind(job)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get::<i64, _>(0).map_err(err)? as u64,
                    r.try_get::<i64, _>(1).map_err(err)? as u32,
                    r.try_get::<i64, _>(2).map_err(err)? as u32,
                    r.try_get(3).map_err(err)?,
                ))
            })
            .collect()
    }

    /// The tables a job has committed to so far.
    pub async fn tables_committed_by(&self, job: &str) -> Result<Vec<String>> {
        let rows =
            sqlx::query("SELECT DISTINCT tbl FROM table_versions WHERE project = $1 AND job = $2")
                .bind(&self.project)
                .bind(job)
                .fetch_all(&self.pool)
                .await
                .map_err(err)?;
        rows.iter()
            .map(|r| r.try_get::<String, _>(0).map_err(err))
            .collect()
    }

    /// The newest version at or before `lance_version` whose commit changed rows or a column
    /// outside `except`: what a reader that gets `except` from elsewhere actually reads.
    pub async fn content_version(
        &self,
        table: &str,
        lance_version: u64,
        except: &[String],
    ) -> Result<u64> {
        let rows = sqlx::query(
            "SELECT lance_version, columns FROM table_versions WHERE project = $1 AND tbl = $2 AND lance_version <= $3 ORDER BY lance_version DESC",
        )
        .bind(&self.project)
        .bind(table)
        .bind(lance_version as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        for r in rows {
            let v: i64 = r.try_get(0).map_err(err)?;
            let columns: Option<String> = r.try_get(1).map_err(err)?;
            let only_except = columns
                .and_then(|c| serde_json::from_str::<Vec<String>>(&c).ok())
                .is_some_and(|cs| cs.iter().all(|c| except.contains(c)));
            if !only_except {
                return Ok(v as u64);
            }
        }
        Ok(lance_version)
    }

    /// The node identities and code keys a job planned for the tables its listed nodes
    /// write: `col` is "" for the node producing the table's rows, else a computed column's
    /// name.
    pub async fn record_identities(&self, job: &str, ids: &[Identity]) -> Result<()> {
        // One transaction: SQLite syncs its WAL once instead of once per statement.
        let mut tx = self.pool.begin().await.map_err(err)?;
        for i in ids {
            sqlx::query(
                "INSERT INTO identities (project, job, tbl, col, key) VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(&self.project)
            .bind(job)
            .bind(&i.table)
            .bind(&i.part)
            .bind(&i.key)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
            sqlx::query(
                "INSERT INTO codes (project, job, tbl, col, code) VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(&self.project)
            .bind(job)
            .bind(&i.table)
            .bind(&i.part)
            .bind(&i.code)
            .execute(&mut *tx)
            .await
            .map_err(err)?;
        }
        tx.commit().await.map_err(err)
    }

    /// The jobs that committed each of `parts` of `table` ("" its rows, else a computed
    /// column), newest first: a job's commit of rows may write any column, an edit writes
    /// none. Each part's list ends at its first complete job that computed it (or recorded
    /// no code keys), whose cells every later job wrote over.
    pub async fn writers(
        &self,
        table: &str,
        parts: &[&str],
    ) -> Result<BTreeMap<String, Vec<Writer>>> {
        let rows = sqlx::query(
            "SELECT job, columns FROM table_versions WHERE project = $1 AND tbl = $2 ORDER BY seq DESC",
        )
        .bind(&self.project)
        .bind(table)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut out: BTreeMap<String, Vec<Writer>> = BTreeMap::new();
        let mut ended: BTreeSet<&str> = BTreeSet::new();
        for r in rows {
            if ended.len() == parts.len() {
                break;
            }
            let Some(job) = r.try_get::<Option<String>, _>(0).map_err(err)? else {
                continue;
            };
            let columns: Option<Vec<String>> = r
                .try_get::<Option<String>, _>(1)
                .map_err(err)?
                .map(|c| serde_json::from_str(&c).unwrap_or_default());
            for p in parts {
                let wrote = columns.as_ref().is_none_or(|cs| cs.iter().any(|c| c == p));
                let list = out.entry(p.to_string()).or_default();
                if !wrote || ended.contains(p) || list.iter().any(|w| w.job == job) {
                    continue;
                }
                let w = self.writer(&job, table, p).await?;
                if w.complete && w.code != WriterCode::NotComputed {
                    ended.insert(p);
                }
                list.push(w);
            }
        }
        out.retain(|_, l| !l.is_empty());
        Ok(out)
    }

    async fn writer(&self, job: &str, table: &str, part: &str) -> Result<Writer> {
        let code: Option<String> = sqlx::query(
            "SELECT code FROM codes WHERE project = $1 AND job = $2 AND tbl = $3 AND col = $4",
        )
        .bind(&self.project)
        .bind(job)
        .bind(table)
        .bind(part)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?
        .map(|r| r.try_get(0).map_err(err))
        .transpose()?;
        let code = match code {
            Some(c) => WriterCode::Recorded(c),
            None => {
                let coded = sqlx::query("SELECT 1 FROM codes WHERE project = $1 AND job = $2")
                    .bind(&self.project)
                    .bind(job)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(err)?
                    .is_some();
                match coded {
                    true => WriterCode::NotComputed,
                    false => WriterCode::Unrecorded,
                }
            }
        };
        let status: Option<String> =
            sqlx::query("SELECT status FROM jobs WHERE project = $1 AND id = $2")
                .bind(&self.project)
                .bind(job)
                .fetch_optional(&self.pool)
                .await
                .map_err(err)?
                .map(|r| r.try_get(0).map_err(err))
                .transpose()?;
        let limited = sqlx::query("SELECT 1 FROM limited WHERE project = $1 AND job = $2")
            .bind(&self.project)
            .bind(job)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?
            .is_some();
        Ok(Writer {
            job: job.to_string(),
            complete: matches!(status.as_deref(), Some("succeeded" | "partial")),
            code,
            limited,
        })
    }

    /// The code key the latest job planning `part` of `table` recorded for it: the current
    /// definition of a part no recipe names (the rows of an op's output).
    pub async fn latest_code(&self, table: &str, part: &str) -> Result<Option<(String, String)>> {
        let row = sqlx::query(
            "SELECT c.job, c.code FROM codes c JOIN jobs j ON j.project = c.project AND j.id = c.job \
             WHERE c.project = $1 AND c.tbl = $2 AND c.col = $3 ORDER BY j.submitted DESC LIMIT 1",
        )
        .bind(&self.project)
        .bind(table)
        .bind(part)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
            .transpose()
    }

    /// Record the code key `job` computed `part` of `table` with, unless it is recorded (a
    /// catalog rebuilt from commit logs).
    pub async fn restore_code(&self, job: &str, table: &str, part: &str, code: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO codes (project, job, tbl, col, code) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
        )
        .bind(&self.project)
        .bind(job)
        .bind(table)
        .bind(part)
        .bind(code)
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    /// The job of the last commit of `table`'s rows at or before `lance_version`, and of each
    /// column committed alone after it (a commit of rows may write any column).
    async fn last_writers(
        &self,
        table: &str,
        lance_version: u64,
    ) -> Result<(Option<String>, BTreeMap<String, Option<String>>)> {
        let rows = sqlx::query(
            "SELECT job, columns FROM table_versions WHERE project = $1 AND tbl = $2 AND lance_version <= $3 ORDER BY seq DESC",
        )
        .bind(&self.project)
        .bind(table)
        .bind(lance_version as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut columns: BTreeMap<String, Option<String>> = BTreeMap::new();
        for r in rows {
            let job: Option<String> = r.try_get(0).map_err(err)?;
            match r.try_get::<Option<String>, _>(1).map_err(err)? {
                None => return Ok((job, columns)),
                Some(c) => {
                    for c in serde_json::from_str::<Vec<String>>(&c).unwrap_or_default() {
                        columns.entry(c).or_insert_with(|| job.clone());
                    }
                }
            }
        }
        Ok((None, columns))
    }

    /// The identities `table` at `lance_version` still has from the jobs that wrote it (by
    /// `col`, as in `record_identities`): the rows', when the last commit of rows came from a
    /// succeeded or partial job that recorded them, and each column's, when its last commit
    /// did. A failed row has no cache entry, so it is computed again either way.
    pub async fn identities(
        &self,
        table: &str,
        lance_version: u64,
    ) -> Result<BTreeMap<String, String>> {
        let (rows_job, last) = self.last_writers(table, lance_version).await?;
        let recorded = sqlx::query(
            "SELECT i.job, i.col, i.key FROM identities i JOIN jobs j ON j.project = i.project AND j.id = i.job \
             WHERE i.project = $1 AND i.tbl = $2 AND j.status IN ('succeeded', 'partial')",
        )
        .bind(&self.project)
        .bind(table)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        let mut out = BTreeMap::new();
        for r in recorded {
            let job: String = r.try_get(0).map_err(err)?;
            let col: String = r.try_get(1).map_err(err)?;
            if last.get(&col).unwrap_or(&rows_job).as_deref() == Some(job.as_str()) {
                out.insert(col, r.try_get(2).map_err(err)?);
            }
        }
        Ok(out)
    }

    /// Record that a job runs with `limit=`: what it commits is a sample.
    pub async fn mark_limited(&self, job: &str) -> Result<()> {
        sqlx::query("INSERT INTO limited (project, job) VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(&self.project)
            .bind(job)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    // ── recipes ────────────────────────────────────────────────────────────────

    /// The current recipe of every column of a table.
    pub async fn current_recipes(&self) -> Result<Vec<RecipeRow>> {
        let rows = sqlx::query(
            "SELECT r.table_name, r.column_name, r.op_key, r.version, r.job, r.defined FROM recipes r \
             WHERE r.project = $1 AND r.defined = (SELECT max(defined) FROM recipes x WHERE x.project = r.project AND x.table_name = r.table_name AND x.column_name = r.column_name)",
        )
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter().map(recipe_row).collect()
    }

    pub async fn all_recipes(&self) -> Result<Vec<RecipeRow>> {
        let rows = sqlx::query("SELECT table_name, column_name, op_key, version, job, defined FROM recipes WHERE project = $1 ORDER BY defined")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter().map(recipe_row).collect()
    }

    /// Record that `p.drop` removed the table or view `name` from the definitions now.
    pub async fn drop_table(&self, name: &str) -> Result<()> {
        sqlx::query("INSERT INTO drops (project, name, dropped) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET dropped = excluded.dropped")
            .bind(&self.project)
            .bind(name)
            .bind(now_micros())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// When each dropped table or view was last dropped (µs).
    pub async fn drops(&self) -> Result<std::collections::BTreeMap<String, i64>> {
        let rows = sqlx::query("SELECT name, dropped FROM drops WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
            .collect()
    }

    /// Make `version` the column's current recipe; defining an earlier version again (a
    /// switch back) makes it current again.
    pub async fn define_recipe(
        &self,
        table: &str,
        column: &str,
        op_key: &str,
        version: &str,
        job: Option<&str>,
    ) -> Result<()> {
        sqlx::query("INSERT INTO recipes (project, table_name, column_name, op_key, version, job, defined) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (project, table_name, column_name, version) DO UPDATE SET op_key = excluded.op_key, job = excluded.job, defined = excluded.defined")
            .bind(&self.project)
            .bind(table)
            .bind(column)
            .bind(op_key)
            .bind(version)
            .bind(job)
            .bind(now_micros())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    // ── sources ────────────────────────────────────────────────────────────────

    /// The rank of source `name` of `table`: the one it got when first added, else a new one.
    /// A source removed (`delete_source`) gets a new rank when it is added again.
    pub async fn reserve_source(&self, table: &str, name: &str) -> Result<i64> {
        if let Some(rank) = self.source_rank(table, name).await? {
            return Ok(rank);
        }
        let rank = self.next(&format!("sources:{table}")).await?;
        sqlx::query("INSERT INTO sources (project, tbl, name, rank, input, job, state) VALUES ($1, $2, $3, $4, NULL, NULL, 'reserved')")
            .bind(&self.project)
            .bind(table)
            .bind(name)
            .bind(rank)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        // Two reservations at once: both take the first.
        Ok(self.source_rank(table, name).await?.unwrap_or(rank))
    }

    async fn source_rank(&self, table: &str, name: &str) -> Result<Option<i64>> {
        let row = sqlx::query("SELECT min(rank) FROM sources WHERE project = $1 AND tbl = $2 AND name = $3 AND state != 'deleted'")
            .bind(&self.project)
            .bind(table)
            .bind(name)
            .fetch_one(&self.pool)
            .await
            .map_err(err)?;
        row.try_get::<Option<i64>, _>(0).map_err(err)
    }

    /// Record `input` as the current source `name` of `table`, defined by `job`.
    pub async fn define_source(
        &self,
        table: &str,
        name: &str,
        input: &str,
        job: &str,
    ) -> Result<()> {
        let rank = self.reserve_source(table, name).await?;
        sqlx::query("UPDATE sources SET input = $4, job = $5, state = 'current' WHERE project = $1 AND tbl = $2 AND rank = $3")
            .bind(&self.project)
            .bind(table)
            .bind(rank)
            .bind(input)
            .bind(job)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Remove source `name` of `table` (`del t.sources[name]`); whether it was current.
    pub async fn delete_source(&self, table: &str, name: &str) -> Result<bool> {
        let current = self.sources(table).await?.iter().any(|s| s.name == name);
        sqlx::query(
            "UPDATE sources SET state = 'deleted' WHERE project = $1 AND tbl = $2 AND name = $3",
        )
        .bind(&self.project)
        .bind(table)
        .bind(name)
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(current)
    }

    /// The current sources of `table`, in rank order.
    pub async fn sources(&self, table: &str) -> Result<Vec<SourceRow>> {
        let rows = sqlx::query("SELECT name, rank, input, job FROM sources WHERE project = $1 AND tbl = $2 AND state = 'current' ORDER BY rank")
            .bind(&self.project)
            .bind(table)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok(SourceRow {
                    name: r.try_get(0).map_err(err)?,
                    rank: r.try_get(1).map_err(err)?,
                    input: r
                        .try_get::<Option<String>, _>(2)
                        .map_err(err)?
                        .unwrap_or_default(),
                    job: r.try_get(3).map_err(err)?,
                })
            })
            .collect()
    }

    // ── ops ────────────────────────────────────────────────────────────────────

    pub async fn record_op(&self, op: &OpRow) -> Result<()> {
        sqlx::query("INSERT INTO ops (project, name, op_key, code_hash, packages, reaches, init, args, defined_in_job, doc, defined) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (project, name, op_key) DO UPDATE SET defined = excluded.defined")
            .bind(&self.project)
            .bind(&op.name)
            .bind(&op.op_key)
            .bind(&op.code_hash)
            .bind(&op.packages)
            .bind(&op.reaches)
            .bind(&op.init)
            .bind(&op.args)
            .bind(&op.defined_in_job)
            .bind(&op.doc)
            .bind(now_micros())
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// The constant arguments of an op's calls in the newest job that ran it.
    pub async fn set_op_args(&self, name: &str, op_key: &str, args: &str) -> Result<()> {
        sqlx::query("UPDATE ops SET args = $1 WHERE project = $2 AND name = $3 AND op_key = $4")
            .bind(args)
            .bind(&self.project)
            .bind(name)
            .bind(op_key)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    pub async fn ops(&self) -> Result<Vec<OpRow>> {
        let rows = sqlx::query("SELECT o.name, o.op_key, o.code_hash, o.packages, o.reaches, o.init, o.args, o.defined_in_job, o.doc, k.keeps FROM ops o LEFT JOIN kept k ON k.project = o.project AND k.name = o.name AND k.op_key = o.op_key WHERE o.project = $1 ORDER BY o.defined")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok(OpRow {
                    name: r.try_get(0).map_err(err)?,
                    op_key: r.try_get(1).map_err(err)?,
                    code_hash: r.try_get(2).map_err(err)?,
                    packages: r.try_get(3).map_err(err)?,
                    reaches: r.try_get(4).map_err(err)?,
                    init: r.try_get(5).map_err(err)?,
                    args: r.try_get(6).map_err(err)?,
                    defined_in_job: r.try_get(7).map_err(err)?,
                    doc: r.try_get(8).map_err(err)?,
                    keeps: r.try_get(9).map_err(err)?,
                })
            })
            .collect()
    }

    /// Op `name` with code `op_key` uses the cells of op key `keeps` (`p.run(keep=[op])`).
    pub async fn keep_cells(&self, name: &str, op_key: &str, keeps: &str) -> Result<()> {
        sqlx::query("INSERT INTO kept (project, name, op_key, keeps) VALUES ($1, $2, $3, $4) ON CONFLICT (project, name, op_key) DO UPDATE SET keeps = excluded.keeps")
            .bind(&self.project)
            .bind(name)
            .bind(op_key)
            .bind(keeps)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// `(op name, op key)` → the op key whose cells it uses.
    pub async fn kept(&self) -> Result<BTreeMap<(String, String), String>> {
        let rows = sqlx::query("SELECT name, op_key, keeps FROM kept WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok((
                    (r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?),
                    r.try_get(2).map_err(err)?,
                ))
            })
            .collect()
    }

    // ── jobs ───────────────────────────────────────────────────────────────────

    pub async fn insert_job(&self, job: &JobRow) -> Result<()> {
        sqlx::query("INSERT INTO jobs (project, id, name, status, submitted, started, finished, git_commit, git_dirty_hash, client_host, targets, pinned, inputs, error, bundle) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)")
            .bind(&self.project)
            .bind(&job.id)
            .bind(&job.name)
            .bind(&job.status)
            .bind(job.submitted)
            .bind(job.started)
            .bind(job.finished)
            .bind(&job.git_commit)
            .bind(&job.git_dirty_hash)
            .bind(&job.client_host)
            .bind(&job.targets)
            .bind(job.pinned as i64)
            .bind(&job.inputs)
            .bind(&job.error)
            .bind(&job.bundle)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    pub async fn set_job_status(&self, id: &str, status: &str, error: Option<&str>) -> Result<()> {
        let now = now_micros();
        let (started, finished) = match status {
            "running" => (Some(now), None),
            "succeeded" | "partial" | "failed" | "cancelled" => (None, Some(now)),
            _ => (None, None),
        };
        sqlx::query("UPDATE jobs SET status = $3, started = COALESCE(started, $4), finished = COALESCE($5, finished), error = COALESCE($6, error) WHERE project = $1 AND id = $2")
            .bind(&self.project)
            .bind(id)
            .bind(status)
            .bind(started)
            .bind(finished)
            .bind(error)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// The code a job's workers run (JSON `CodeRef`): its pickled call sites and import paths.
    pub async fn set_job_code(&self, id: &str, code: &str) -> Result<()> {
        sqlx::query("INSERT INTO job_code (project, job, code) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO UPDATE SET code = excluded.code")
            .bind(&self.project)
            .bind(id)
            .bind(code)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Every job's code (JSON `CodeRef`).
    pub async fn job_codes(&self) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT code FROM job_code WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter().map(|r| r.try_get(0).map_err(err)).collect()
    }

    pub async fn job_code(&self, id: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT code FROM job_code WHERE project = $1 AND job = $2")
            .bind(&self.project)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?;
        row.map(|r| r.try_get(0).map_err(err)).transpose()
    }

    /// The definitions a job was submitted with (JSON `GraphSpec`), for `fg diagram`.
    /// The definitions job `id` was submitted with (JSON `GraphSpec`), if recorded.
    pub async fn job_graph(&self, id: &str) -> Result<Option<Arc<str>>> {
        if let Some(g) = self.graphs.lock().unwrap().get(id) {
            return Ok(Some(g.clone()));
        }
        let graph: Option<String> =
            sqlx::query("SELECT graph FROM job_graphs WHERE project = $1 AND job = $2")
                .bind(&self.project)
                .bind(id)
                .fetch_optional(&self.pool)
                .await
                .map_err(err)?
                .map(|r| r.try_get(0).map_err(err))
                .transpose()?;
        Ok(graph.map(|g| {
            let g: Arc<str> = g.into();
            self.graphs
                .lock()
                .unwrap()
                .insert(id.to_string(), g.clone());
            g
        }))
    }

    pub async fn set_job_graph(&self, id: &str, graph: &str) -> Result<()> {
        sqlx::query("INSERT INTO job_graphs (project, job, graph) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO UPDATE SET graph = excluded.graph")
            .bind(&self.project)
            .bind(id)
            .bind(graph)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        self.graphs
            .lock()
            .unwrap()
            .insert(id.to_string(), graph.into());
        Ok(())
    }

    /// A job's per-op counters (JSON): while it runs, as of its last commit; the final ones
    /// once it ended.
    pub async fn set_job_progress(&self, id: &str, progress: &str) -> Result<()> {
        sqlx::query("UPDATE job_graphs SET progress = $3 WHERE project = $1 AND job = $2")
            .bind(&self.project)
            .bind(id)
            .bind(progress)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// `(job, graph)` of every job, in submit order. Only the graphs this process has not
    /// read yet come from the database; the rest from memory.
    pub async fn job_graphs(&self) -> Result<Vec<(String, Arc<str>)>> {
        let ids: Vec<String> = sqlx::query("SELECT g.job FROM job_graphs g JOIN jobs j ON j.project = g.project AND j.id = g.job WHERE g.project = $1 ORDER BY j.submitted, g.job")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?
            .iter()
            .map(|r| r.try_get(0).map_err(err))
            .collect::<Result<_>>()?;
        let missing: Vec<String> = {
            let known = self.graphs.lock().unwrap();
            ids.iter()
                .filter(|j| !known.contains_key(*j))
                .cloned()
                .collect()
        };
        for chunk in missing.chunks(GRAPHS_PER_QUERY) {
            let marks: Vec<String> = (0..chunk.len()).map(|i| format!("${}", i + 2)).collect();
            // Only the placeholders are formatted in; the ids are bound.
            let mut q = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT job, graph FROM job_graphs WHERE project = $1 AND job IN ({})",
                marks.join(", ")
            )))
            .bind(&self.project);
            for j in chunk {
                q = q.bind(j.as_str());
            }
            let rows = q.fetch_all(&self.pool).await.map_err(err)?;
            let mut known = self.graphs.lock().unwrap();
            for r in rows {
                let job: String = r.try_get(0).map_err(err)?;
                let graph: String = r.try_get(1).map_err(err)?;
                known.insert(job, graph.into());
            }
        }
        let mut known = self.graphs.lock().unwrap();
        let current: BTreeSet<&str> = ids.iter().map(String::as_str).collect();
        known.retain(|j, _| current.contains(j.as_str()));
        Ok(ids
            .into_iter()
            .filter_map(|j| known.get(&j).cloned().map(|g| (j, g)))
            .collect())
    }

    /// The per-op counters (JSON) each job recorded last (`set_job_progress`), by job.
    pub async fn job_progresses(&self) -> Result<HashMap<String, String>> {
        sqlx::query(
            "SELECT job, progress FROM job_graphs WHERE project = $1 AND progress IS NOT NULL",
        )
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?
        .iter()
        .map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
        .collect()
    }

    pub async fn set_job_inputs(&self, id: &str, inputs: &str) -> Result<()> {
        sqlx::query("UPDATE jobs SET inputs = $3 WHERE project = $1 AND id = $2")
            .bind(&self.project)
            .bind(id)
            .bind(inputs)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Remove the history of `jobs` (retention): their rows in `jobs` and in every table that
    /// records something per job. `collected` keeps them, so reading a version of one is
    /// `VersionGone`, naming the job.
    /// Each table's latest commit time (µs).
    pub async fn latest_commits(&self) -> Result<BTreeMap<String, i64>> {
        let rows = sqlx::query(
            "SELECT tbl, max(time) FROM table_versions WHERE project = $1 GROUP BY tbl",
        )
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter()
            .map(|r| Ok((r.try_get(0).map_err(err)?, r.try_get(1).map_err(err)?)))
            .collect()
    }

    /// The other projects of the catalog whose store is `store`.
    pub async fn others_in_store(&self, store: &str) -> Result<Vec<String>> {
        let rows = sqlx::query("SELECT name FROM projects WHERE name <> $1 AND store = $2")
            .bind(&self.project)
            .bind(store)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter().map(|r| r.try_get(0).map_err(err)).collect()
    }

    /// `fg project rm`: every row of the project, in one transaction.
    pub async fn forget_project(&self) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        for sql in [
            "DELETE FROM counters WHERE project = $1",
            "DELETE FROM tables WHERE project = $1",
            "DELETE FROM table_versions WHERE project = $1",
            "DELETE FROM recipes WHERE project = $1",
            "DELETE FROM ops WHERE project = $1",
            "DELETE FROM jobs WHERE project = $1",
            "DELETE FROM calls WHERE project = $1",
            "DELETE FROM workers WHERE project = $1",
            "DELETE FROM secrets WHERE project = $1",
            "DELETE FROM shares WHERE project = $1",
            "DELETE FROM views WHERE project = $1",
            "DELETE FROM logs WHERE project = $1",
            "DELETE FROM leases WHERE project = $1",
            "DELETE FROM collected WHERE project = $1",
            "DELETE FROM limited WHERE project = $1",
            "DELETE FROM codes WHERE project = $1",
            "DELETE FROM identities WHERE project = $1",
            "DELETE FROM stores WHERE project = $1",
            "DELETE FROM locations WHERE project = $1",
            "DELETE FROM job_graphs WHERE project = $1",
            "DELETE FROM job_code WHERE project = $1",
            "DELETE FROM drops WHERE project = $1",
            "DELETE FROM disk_cached WHERE project = $1",
            "DELETE FROM sources WHERE project = $1",
            "DELETE FROM kept WHERE project = $1",
            "DELETE FROM declared WHERE project = $1",
            "DELETE FROM projects WHERE name = $1",
        ] {
            sqlx::query(sql)
                .bind(&self.project)
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
        tx.commit().await.map_err(err)
    }

    pub async fn forget_jobs(&self, jobs: &[String]) -> Result<()> {
        let mut tx = self.pool.begin().await.map_err(err)?;
        for job in jobs {
            for sql in [
                "DELETE FROM calls WHERE project = $1 AND job = $2",
                "DELETE FROM leases WHERE project = $1 AND job = $2",
                "DELETE FROM codes WHERE project = $1 AND job = $2",
                "DELETE FROM identities WHERE project = $1 AND job = $2",
                "DELETE FROM limited WHERE project = $1 AND job = $2",
                "DELETE FROM job_graphs WHERE project = $1 AND job = $2",
                "DELETE FROM job_code WHERE project = $1 AND job = $2",
                "DELETE FROM jobs WHERE project = $1 AND id = $2",
            ] {
                sqlx::query(sql)
                    .bind(&self.project)
                    .bind(job)
                    .execute(&mut *tx)
                    .await
                    .map_err(err)?;
            }
        }
        tx.commit().await.map_err(err)
    }

    /// Remove recorded op versions (`name`, `op_key`).
    pub async fn forget_ops(&self, ops: &[(String, String)]) -> Result<()> {
        for (name, key) in ops {
            for sql in [
                "DELETE FROM ops WHERE project = $1 AND name = $2 AND op_key = $3",
                "DELETE FROM kept WHERE project = $1 AND name = $2 AND op_key = $3",
            ] {
                sqlx::query(sql)
                    .bind(&self.project)
                    .bind(name)
                    .bind(key)
                    .execute(&self.pool)
                    .await
                    .map_err(err)?;
            }
        }
        Ok(())
    }

    /// Remove recipe versions (`table`, `column`, `version`).
    pub async fn forget_recipes(&self, recipes: &[(String, String, String)]) -> Result<()> {
        for (table, column, version) in recipes {
            sqlx::query("DELETE FROM recipes WHERE project = $1 AND table_name = $2 AND column_name = $3 AND version = $4")
                .bind(&self.project)
                .bind(table)
                .bind(column)
                .bind(version)
                .execute(&self.pool)
                .await
                .map_err(err)?;
        }
        Ok(())
    }

    pub async fn pin_job(&self, id: &str) -> Result<()> {
        let done = sqlx::query("UPDATE jobs SET pinned = 1 WHERE project = $1 AND id = $2")
            .bind(&self.project)
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        if done.rows_affected() == 0 {
            return Err(Error::NotFound(format!("job {id}")));
        }
        Ok(())
    }

    /// Record that GC removed the versions of an unpinned job: reading them is `VersionGone`.
    pub async fn mark_collected(&self, job: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO collected (project, job, time) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO NOTHING",
        )
        .bind(&self.project)
        .bind(job)
        .bind(now_micros())
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    pub async fn is_collected(&self, job: &str) -> Result<bool> {
        let row = sqlx::query("SELECT job FROM collected WHERE project = $1 AND job = $2")
            .bind(&self.project)
            .bind(job)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?;
        Ok(row.is_some())
    }

    // ── views ──────────────────────────────────────────────────────────────────

    pub async fn define_view(&self, v: &ViewRow) -> Result<()> {
        sqlx::query(
            "INSERT INTO views (project, name, sql, params, stored) VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (project, name) DO UPDATE SET sql = excluded.sql, params = excluded.params, stored = excluded.stored",
        )
        .bind(&self.project)
        .bind(&v.name)
        .bind(&v.sql)
        .bind(&v.params)
        .bind(i64::from(v.stored))
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(())
    }

    pub async fn view(&self, name: &str) -> Result<Option<ViewRow>> {
        let row = sqlx::query(
            "SELECT name, sql, params, stored FROM views WHERE project = $1 AND name = $2",
        )
        .bind(&self.project)
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.map(|r| {
            Ok(ViewRow {
                name: r.try_get(0).map_err(err)?,
                sql: r.try_get(1).map_err(err)?,
                params: r.try_get(2).map_err(err)?,
                stored: r.try_get::<i64, _>(3).map_err(err)? != 0,
            })
        })
        .transpose()
    }

    /// The newest succeeded call of an op or view.
    pub async fn last_succeeded_call(&self, op: &str) -> Result<Option<CallRow>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 AND op = $2 AND status = 'succeeded' ORDER BY started DESC LIMIT 1"
        )))
        .bind(&self.project)
        .bind(op)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.as_ref().map(call_row).transpose()
    }

    pub async fn job(&self, id: &str) -> Result<Option<JobRow>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{JOB_SELECT} WHERE project = $1 AND id = $2"
        )))
        .bind(&self.project)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.as_ref().map(job_row).transpose()
    }

    /// A job's per-op counters (JSON), as `set_job_progress` last recorded them.
    pub async fn job_progress(&self, job: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT progress FROM job_graphs WHERE project = $1 AND job = $2")
            .bind(&self.project)
            .bind(job)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?;
        Ok(row
            .map(|r| r.try_get::<Option<String>, _>(0))
            .transpose()
            .map_err(err)?
            .flatten())
    }

    pub async fn jobs(&self) -> Result<Vec<JobRow>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{JOB_SELECT} WHERE project = $1 ORDER BY submitted"
        )))
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter().map(job_row).collect()
    }

    // ── calls (streaming, source and set-based: one record per call) ───────────

    pub async fn upsert_call(&self, c: &CallRow) -> Result<()> {
        sqlx::query("INSERT INTO calls (project, id, job, op, call_key, tbl, status, rows_out, result_blob, cursor, started, finished, base) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                     ON CONFLICT (project, id) DO UPDATE SET status = excluded.status, rows_out = excluded.rows_out, result_blob = excluded.result_blob, cursor = excluded.cursor, finished = excluded.finished")
            .bind(&self.project)
            .bind(&c.id)
            .bind(&c.job)
            .bind(&c.op)
            .bind(&c.call_key)
            .bind(&c.table)
            .bind(&c.status)
            .bind(c.rows_out)
            .bind(&c.result_blob)
            .bind(&c.cursor)
            .bind(c.started)
            .bind(c.finished)
            .bind(&c.base)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// The newest call with this key.
    pub async fn call_by_key(&self, call_key: &str) -> Result<Option<CallRow>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 AND call_key = $2 ORDER BY started DESC LIMIT 1"
        )))
        .bind(&self.project)
        .bind(call_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.as_ref().map(call_row).transpose()
    }

    /// The newest succeeded call of a call site.
    pub async fn latest_call(&self, base: &str) -> Result<Option<CallRow>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 AND base = $2 AND status = 'succeeded' ORDER BY finished DESC LIMIT 1"
        )))
        .bind(&self.project)
        .bind(base)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.as_ref().map(call_row).transpose()
    }

    /// Calls of a job still recorded as running (after a restart they are resumed).
    pub async fn running_calls(&self, job: &str) -> Result<Vec<CallRow>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 AND job = $2 AND status = 'running'"
        )))
        .bind(&self.project)
        .bind(job)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter().map(call_row).collect()
    }

    pub async fn call(&self, id: &str) -> Result<Option<CallRow>> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 AND id = $2"
        )))
        .bind(&self.project)
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(err)?;
        row.as_ref().map(call_row).transpose()
    }

    pub async fn calls(&self) -> Result<Vec<CallRow>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "{CALL_SELECT} WHERE project = $1 ORDER BY started"
        )))
        .bind(&self.project)
        .fetch_all(&self.pool)
        .await
        .map_err(err)?;
        rows.iter().map(call_row).collect()
    }

    // ── workers and secrets ────────────────────────────────────────────────────

    pub async fn upsert_worker(&self, w: &WorkerRow) -> Result<()> {
        sqlx::query("INSERT INTO workers (project, name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
                     ON CONFLICT (project, name, process) DO UPDATE SET alive = excluded.alive, ops = excluded.ops, transport = excluded.transport, status = excluded.status, reason = excluded.reason")
            .bind(&self.project)
            .bind(&w.name)
            .bind(&w.process)
            .bind(&w.host)
            .bind(&w.env)
            .bind(w.cpu)
            .bind(w.gpu)
            .bind(&w.memory)
            .bind(&w.ops)
            .bind(&w.transport)
            .bind(w.started)
            .bind(w.alive as i64)
            .bind(w.status.as_str())
            .bind(&w.reason)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// The code version a process of `worker` in another language declared for each op it
    /// serves; the last declaration of an op replaces the one before.
    pub async fn declare_code(&self, worker: &str, code: &BTreeMap<String, String>) -> Result<()> {
        for (op, version) in code {
            sqlx::query(
                "INSERT INTO declared (project, worker, op, code) VALUES ($1, $2, $3, $4) \
                         ON CONFLICT (project, worker, op) DO UPDATE SET code = excluded.code",
            )
            .bind(&self.project)
            .bind(worker)
            .bind(op)
            .bind(version)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        }
        Ok(())
    }

    /// Every declared code version: (worker, op, version).
    pub async fn declared_code(&self) -> Result<Vec<(String, String, String)>> {
        let rows = sqlx::query("SELECT worker, op, code FROM declared WHERE project = $1")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok((
                    r.try_get(0).map_err(err)?,
                    r.try_get(1).map_err(err)?,
                    r.try_get(2).map_err(err)?,
                ))
            })
            .collect()
    }

    /// Remove the exited workers started before `before` (µs); how many.
    pub async fn forget_workers(&self, before: i64) -> Result<u64> {
        let done = sqlx::query(
            "DELETE FROM workers WHERE project = $1 AND status = 'exited' AND started < $2",
        )
        .bind(&self.project)
        .bind(before)
        .execute(&self.pool)
        .await
        .map_err(err)?;
        Ok(done.rows_affected())
    }

    pub async fn workers(&self) -> Result<Vec<WorkerRow>> {
        let rows = sqlx::query("SELECT name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason FROM workers WHERE project = $1 ORDER BY started")
            .bind(&self.project)
            .fetch_all(&self.pool)
            .await
            .map_err(err)?;
        rows.iter()
            .map(|r| {
                Ok(WorkerRow {
                    name: r.try_get(0).map_err(err)?,
                    process: r.try_get(1).map_err(err)?,
                    host: r.try_get(2).map_err(err)?,
                    env: r.try_get(3).map_err(err)?,
                    cpu: r.try_get(4).map_err(err)?,
                    gpu: r.try_get(5).map_err(err)?,
                    memory: r.try_get(6).map_err(err)?,
                    ops: r.try_get(7).map_err(err)?,
                    transport: r.try_get(8).map_err(err)?,
                    started: r.try_get(9).map_err(err)?,
                    alive: r.try_get::<i64, _>(10).map_err(err)? != 0,
                    status: crate::catalog::WorkerStatus::parse(
                        &r.try_get::<String, _>(11).map_err(err)?,
                    )
                    .ok_or_else(|| Error::Storage("unknown worker status".into()))?,
                    reason: r.try_get(12).map_err(err)?,
                })
            })
            .collect()
    }

    pub async fn set_secret(&self, name: &str, value: &str) -> Result<()> {
        sqlx::query("INSERT INTO secrets (project, name, value) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET value = excluded.value")
            .bind(&self.project)
            .bind(name)
            .bind(value)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Let organization `reader` (or `public`: every one) read `table` (`fg share`).
    pub async fn share(&self, table: &str, reader: &str) -> Result<()> {
        sqlx::query("INSERT INTO shares (project, tbl, reader) VALUES ($1, $2, $3) ON CONFLICT (project, tbl, reader) DO NOTHING")
            .bind(&self.project)
            .bind(table)
            .bind(reader)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    pub async fn unshare(&self, table: &str, reader: &str) -> Result<()> {
        sqlx::query("DELETE FROM shares WHERE project = $1 AND tbl = $2 AND reader = $3")
            .bind(&self.project)
            .bind(table)
            .bind(reader)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(())
    }

    /// Table → the organizations it is shared with (`public`: every one), sorted.
    pub async fn shares(&self) -> Result<BTreeMap<String, Vec<String>>> {
        let rows =
            sqlx::query("SELECT tbl, reader FROM shares WHERE project = $1 ORDER BY tbl, reader")
                .bind(&self.project)
                .fetch_all(&self.pool)
                .await
                .map_err(err)?;
        let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for r in rows {
            out.entry(r.try_get(0).map_err(err)?)
                .or_default()
                .push(r.try_get(1).map_err(err)?);
        }
        Ok(out)
    }

    /// Remove a secret; whether it existed.
    pub async fn remove_secret(&self, name: &str) -> Result<bool> {
        let done = sqlx::query("DELETE FROM secrets WHERE project = $1 AND name = $2")
            .bind(&self.project)
            .bind(name)
            .execute(&self.pool)
            .await
            .map_err(err)?;
        Ok(done.rows_affected() > 0)
    }

    pub async fn secret(&self, name: &str) -> Result<Option<String>> {
        let row = sqlx::query("SELECT value FROM secrets WHERE project = $1 AND name = $2")
            .bind(&self.project)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
            .map_err(err)?;
        row.map(|r| r.try_get(0).map_err(err)).transpose()
    }
}

const JOB_SELECT: &str = "SELECT id, name, status, submitted, started, finished, git_commit, git_dirty_hash, client_host, targets, pinned, inputs, error, bundle FROM jobs";
const CALL_SELECT: &str = "SELECT id, job, op, call_key, tbl, status, rows_out, result_blob, cursor, started, finished, base FROM calls";

fn recipe_row(r: &AnyRow) -> Result<RecipeRow> {
    Ok(RecipeRow {
        table_name: r.try_get(0).map_err(err)?,
        column: r.try_get(1).map_err(err)?,
        op_key: r.try_get(2).map_err(err)?,
        version: r.try_get(3).map_err(err)?,
        job: r.try_get(4).map_err(err)?,
        defined: r.try_get(5).map_err(err)?,
    })
}

fn job_row(r: &AnyRow) -> Result<JobRow> {
    Ok(JobRow {
        id: r.try_get(0).map_err(err)?,
        name: r.try_get(1).map_err(err)?,
        status: r.try_get(2).map_err(err)?,
        submitted: r.try_get(3).map_err(err)?,
        started: r.try_get(4).map_err(err)?,
        finished: r.try_get(5).map_err(err)?,
        git_commit: r.try_get(6).map_err(err)?,
        git_dirty_hash: r.try_get(7).map_err(err)?,
        client_host: r.try_get(8).map_err(err)?,
        targets: r.try_get(9).map_err(err)?,
        pinned: r.try_get::<i64, _>(10).map_err(err)? != 0,
        inputs: r.try_get(11).map_err(err)?,
        error: r.try_get(12).map_err(err)?,
        bundle: r.try_get(13).map_err(err)?,
    })
}

fn call_row(r: &AnyRow) -> Result<CallRow> {
    Ok(CallRow {
        id: r.try_get(0).map_err(err)?,
        job: r.try_get(1).map_err(err)?,
        op: r.try_get(2).map_err(err)?,
        call_key: r.try_get(3).map_err(err)?,
        table: r.try_get(4).map_err(err)?,
        status: r.try_get(5).map_err(err)?,
        rows_out: r.try_get(6).map_err(err)?,
        result_blob: r.try_get(7).map_err(err)?,
        cursor: r.try_get(8).map_err(err)?,
        started: r.try_get(9).map_err(err)?,
        finished: r.try_get(10).map_err(err)?,
        base: r.try_get(11).map_err(err)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::WorkerStatus;

    /// `(table, column)` of every catalog table, sorted.
    async fn columns(cat: &Catalog, sql: &'static str) -> Vec<(String, String)> {
        let rows = sqlx::query(sql).fetch_all(&cat.pool).await.unwrap();
        let mut out: Vec<(String, String)> = rows
            .iter()
            .map(|r| (r.try_get(0).unwrap(), r.try_get(1).unwrap()))
            .collect();
        out.sort();
        out
    }

    /// A Postgres server of its own in `dir` (initdb and pg_ctl from PATH), stopped on drop.
    struct Postgres {
        dir: std::path::PathBuf,
        port: u16,
    }

    /// Run a command quietly; the server pg_ctl starts must not hold our pipes.
    fn run(cmd: &str, args: &[&str]) -> bool {
        std::process::Command::new(cmd)
            .args(args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|s| s.success())
    }

    impl Postgres {
        fn start(dir: &std::path::Path) -> Option<Postgres> {
            let data = dir.join("pg");
            let ok = run(
                "initdb",
                &["-D", data.to_str()?, "--auth=trust", "-U", "fg"],
            );
            let port = std::net::TcpListener::bind("127.0.0.1:0")
                .ok()?
                .local_addr()
                .ok()?
                .port();
            let opts = format!("-h 127.0.0.1 -p {port} -k {}", dir.display());
            let log = dir.join("pg.log");
            let started = ok
                && run(
                    "pg_ctl",
                    &[
                        "-D",
                        data.to_str()?,
                        "-o",
                        &opts,
                        "-l",
                        log.to_str()?,
                        "-w",
                        "start",
                    ],
                );
            started.then(|| Postgres { dir: data, port })
        }
    }

    impl Drop for Postgres {
        fn drop(&mut self) {
            run(
                "pg_ctl",
                &["-D", self.dir.to_str().unwrap(), "-m", "immediate", "stop"],
            );
        }
    }

    #[tokio::test]
    async fn postgres_and_sqlite_migrate_to_the_same_schema() {
        let dir = tempfile::tempdir().unwrap();
        let Some(pg) = Postgres::start(dir.path()) else {
            eprintln!("SKIPPED: no initdb/pg_ctl on PATH to start a Postgres");
            return;
        };
        let url = format!("postgres://fg@127.0.0.1:{}/postgres", pg.port);
        let on_pg = Catalog::open(&url, "p", "/s").await.unwrap();
        let sqlite = format!("sqlite://{}", dir.path().join("c.db").display());
        let on_sqlite = Catalog::open(&sqlite, "p", "/s").await.unwrap();
        let pg_columns = columns(
            &on_pg,
            "SELECT table_name::text, column_name::text FROM information_schema.columns WHERE table_schema = 'public'",
        )
        .await;
        let sqlite_columns = columns(
            &on_sqlite,
            "SELECT m.name, c.name FROM sqlite_master m JOIN pragma_table_info(m.name) c WHERE m.type = 'table'",
        )
        .await;
        assert!(!pg_columns.is_empty());
        assert_eq!(pg_columns, sqlite_columns);
    }

    #[tokio::test]
    async fn content_version_skips_commits_of_excepted_columns() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("c.db").display());
        let cat = Catalog::open(&url, "p", "/s").await.unwrap();
        let frames = ["frames".to_string()];
        cat.record_commit("t", 1, None, 4, None).await.unwrap();
        cat.record_commit("t", 2, Some("job-1"), 4, Some(&frames))
            .await
            .unwrap();
        cat.record_commit("t", 3, Some("job-2"), 4, Some(&["label".to_string()]))
            .await
            .unwrap();
        cat.record_commit("t", 4, Some("job-3"), 4, Some(&frames))
            .await
            .unwrap();
        assert_eq!(cat.content_version("t", 4, &frames).await.unwrap(), 3);
        assert_eq!(cat.content_version("t", 2, &frames).await.unwrap(), 1);
        assert_eq!(cat.content_version("t", 4, &[]).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn forget_workers_removes_exited_workers_started_before_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("c.db").display());
        let cat = Catalog::open(&url, "p", "/s").await.unwrap();
        let worker = |process: &str, started, status| WorkerRow {
            name: "w".into(),
            process: process.into(),
            host: "h".into(),
            env: None,
            cpu: 1.0,
            gpu: 0.0,
            memory: "1G".into(),
            ops: "[]".into(),
            transport: "shm".into(),
            started,
            alive: false,
            status,
            reason: None,
        };
        for w in [
            worker("old-exited", 1, WorkerStatus::Exited),
            worker("old-running", 1, WorkerStatus::Running),
            worker("new-exited", 10, WorkerStatus::Exited),
        ] {
            cat.upsert_worker(&w).await.unwrap();
        }
        assert_eq!(cat.forget_workers(5).await.unwrap(), 1);
        let left: Vec<String> = cat
            .workers()
            .await
            .unwrap()
            .into_iter()
            .map(|w| w.process)
            .collect();
        assert_eq!(left, ["old-running", "new-exited"]);
    }

    #[tokio::test]
    async fn sequence_and_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("c.db").display());
        let cat = Catalog::open(&url, "p", "/s").await.unwrap();
        assert_eq!(cat.next("commit").await.unwrap(), 1);
        assert_eq!(cat.next("commit").await.unwrap(), 2);
        cat.ensure_table("t", "editable").await.unwrap();
        assert_eq!(cat.reserve_positions("t", 3).await.unwrap(), 0);
        assert_eq!(cat.reserve_positions("t", 2).await.unwrap(), 3);
        let job = JobRow {
            id: "job-1".into(),
            name: None,
            status: "queued".into(),
            submitted: 1,
            started: None,
            finished: None,
            git_commit: None,
            git_dirty_hash: None,
            bundle: None,
            client_host: None,
            targets: "[]".into(),
            pinned: false,
            inputs: "[]".into(),
            error: None,
        };
        cat.insert_job(&job).await.unwrap();
        cat.set_job_status("job-1", "running", None).await.unwrap();
        cat.set_job_status("job-1", "succeeded", None)
            .await
            .unwrap();
        let j = cat.job("job-1").await.unwrap().unwrap();
        assert_eq!(j.status, "succeeded");
        assert!(j.started.is_some() && j.finished.is_some());
        let other = Catalog::open(&url, "q", "/s").await.unwrap();
        assert!(
            other.job("job-1").await.unwrap().is_none(),
            "projects are isolated"
        );
    }

    /// Graphs come in submit order whichever process recorded them, past one query's worth
    /// of ids, and a forgotten job's graph leaves the listing.
    #[tokio::test]
    async fn job_graphs_in_submit_order_across_processes() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("c.db").display());
        let (writer, reader) = (
            Catalog::open(&url, "p", "/s").await.unwrap(),
            Catalog::open(&url, "p", "/s").await.unwrap(),
        );
        let n = GRAPHS_PER_QUERY + 5;
        for i in 0..n {
            let id = format!("job-{i:03}");
            writer
                .insert_job(&JobRow {
                    id: id.clone(),
                    name: None,
                    status: "succeeded".into(),
                    submitted: i as i64,
                    started: None,
                    finished: None,
                    git_commit: None,
                    git_dirty_hash: None,
                    bundle: None,
                    client_host: None,
                    targets: "[]".into(),
                    pinned: false,
                    inputs: "[]".into(),
                    error: None,
                })
                .await
                .unwrap();
            writer
                .set_job_graph(&id, &format!("{{\"n\":{i}}}"))
                .await
                .unwrap();
        }
        writer.set_job_progress("job-001", "{}").await.unwrap();
        let first = reader.job_graphs().await.unwrap();
        assert_eq!(first.len(), n);
        for (i, (job, graph)) in first.iter().enumerate() {
            assert_eq!(job, &format!("job-{i:03}"));
            assert_eq!(&**graph, format!("{{\"n\":{i}}}"));
        }
        writer.forget_jobs(&["job-002".into()]).await.unwrap();
        let again = reader.job_graphs().await.unwrap();
        assert_eq!(again.len(), n - 1);
        assert!(again.iter().all(|(j, _)| j != "job-002"));
        assert_eq!(
            reader.job_graph("job-003").await.unwrap().as_deref(),
            Some("{\"n\":3}")
        );
        let progress = reader.job_progresses().await.unwrap();
        assert_eq!(progress.keys().collect::<Vec<_>>(), ["job-001"]);
    }
}
