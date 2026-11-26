//! The catalog (spec 5.51-5.54): one per server (or per test-mode project), `project` first
//! in every call. Reads wait for the transactions in flight at their start (5.52); every
//! transaction is unsynced (5.54) but the counter reservations (5.53).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use fg_core::{Error, Key, Result};
use fg_protocol::{CallRecord, CallStatus, Covered, FragmentRef};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sqlx::AnyConnection;
use sqlx::any::{AnyArguments, AnyPoolOptions, AnyRow};
use sqlx::pool::PoolConnection;
use sqlx::{Any, AnyPool, Decode, Row, Type};

use crate::catalog::records::{
    CallRow, Identity, JobRow, KeptRow, LeaseRow, OpRow, RecipeRow, SourceRow, TableRow, ViewRow,
    WorkerRow, WorkerStatus, Writer, WriterCode,
};
use crate::catalog::schema::SCHEMA;
use crate::tables::TableKind;

pub fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

pub struct Catalog {
    url: String,
    pool: AnyPool,
    backend: Backend,
    /// transactions begun and not committed; reads wait for those in flight at their start
    inflight: Arc<InFlight>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Sqlite,
    Postgres,
}

#[derive(Default)]
struct InFlight {
    next: AtomicU64,
    open: Mutex<BTreeSet<u64>>,
    done: tokio::sync::Notify,
}

impl InFlight {
    fn finish(&self, id: u64) {
        if self.open.lock().remove(&id) {
            self.done.notify_waiters();
        }
    }
}

/// An unsynced catalog transaction (spec 5.54). Dropped without `commit`, it rolls back and
/// leaves the in-flight set. `tx` is an Option only so `commit` can take it out.
pub struct CatalogTx<'a> {
    tx: Option<sqlx::Transaction<'a, Any>>,
    id: u64,
    inflight: Arc<InFlight>,
}

/// One `table_versions` row, field for column (spec 5.51, §5 types).
#[derive(Clone, Debug, PartialEq)]
pub struct VersionRow {
    pub table: String,
    pub seq: u64,
    pub version: u64,
    pub jobs: Vec<String>,
    pub kind: VersionKind,
    pub rows: u64,
    pub time: i64,
    pub columns: Vec<String>,
    pub files: VersionFiles,
    pub manifest_size: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct VersionFiles {
    pub added: Vec<String>,
    pub removed: Vec<String>,
}

/// spec §5 types, 5.33: Job = took a part (edits riding it included); Edit = edits only;
/// Declare = AddColumns; Widen; Records = calls_recent records or moves; Compact = rewrite
/// groups only (5.23); Index = CreateIndex / DropIndex; Drop = Overwrite or a drop's Delete;
/// Gc = gc's Deletes, DropColumns and prune; Restore; Move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionKind {
    Job,
    Edit,
    Declare,
    Widen,
    Records,
    Compact,
    Index,
    Drop,
    Gc,
    Restore,
    Move,
}

use VersionKind as K;
const KINDS: [(VersionKind, &str); 11] = [
    (K::Job, "job"),
    (K::Edit, "edit"),
    (K::Declare, "declare"),
    (K::Widen, "widen"),
    (K::Records, "records"),
    (K::Compact, "compact"),
    (K::Index, "index"),
    (K::Drop, "drop"),
    (K::Gc, "gc"),
    (K::Restore, "restore"),
    (K::Move, "move"),
];

impl VersionKind {
    /// The `fg.kind` and `table_versions.kind` text (spec 5.49).
    pub fn as_str(self) -> &'static str {
        KINDS
            .iter()
            .find(|(k, _)| *k == self)
            .map(|(_, s)| *s)
            .unwrap_or("job")
    }

    pub fn parse(s: &str) -> Option<VersionKind> {
        KINDS.iter().find(|(_, t)| *t == s).map(|(k, _)| *k)
    }
}

type Q = sqlx::query::Query<'static, Any, AnyArguments>;

fn err(e: sqlx::Error) -> Error {
    Error::catalog(e)
}

/// `sql` with the string arguments bound in order.
fn q(sql: &'static str, args: &[&str]) -> Q {
    args.iter()
        .fold(sqlx::query(sql), |q, a| q.bind(a.to_string()))
}

fn get<'r, T: Decode<'r, Any> + Type<Any>>(r: &'r AnyRow, i: usize) -> Result<T> {
    r.try_get(i).map_err(err)
}

fn u(r: &AnyRow, i: usize) -> Result<u64> {
    Ok(get::<i64>(r, i)? as u64)
}

fn first<T: for<'r> Decode<'r, Any> + Type<Any>>(r: &AnyRow) -> Result<T> {
    get(r, 0)
}

fn two<A: for<'r> Decode<'r, Any> + Type<Any>, B: for<'r> Decode<'r, Any> + Type<Any>>(
    r: &AnyRow,
) -> Result<(A, B)> {
    Ok((get(r, 0)?, get(r, 1)?))
}

fn three(r: &AnyRow) -> Result<(String, String, String)> {
    Ok((get(r, 0)?, get(r, 1)?, get(r, 2)?))
}

fn json<T: Serialize>(v: &T) -> String {
    serde_json::to_string(v).unwrap_or_default()
}

fn parsed<T, F: Fn(&str) -> Option<T>>(what: &str, s: String, f: F) -> Result<T> {
    f(&s).ok_or_else(|| Error::Catalog(format!("unknown {what} {s:?}")))
}

const JOB_SELECT: &str = "SELECT id, name, status, submitted, started, finished, git_commit, git_dirty_hash, client_host, targets, pinned, inputs, outputs, error, bundle FROM jobs";
const CALL_SELECT: &str = "SELECT id, job, op, call_key, tbl, status, rows_out, result_blob, cursor, started, finished, base FROM calls";
const VERSION_SELECT: &str = "SELECT tbl, seq, lance_version, jobs, kind, rows, time, columns, files, manifest_size FROM table_versions";
const RECIPE_SELECT: &str =
    "SELECT table_name, column_name, op_key, version, job, defined FROM recipes";
const IDENTITY_SELECT: &str = "SELECT i.tbl, i.col, i.key, COALESCE(c.code, '') FROM identities i LEFT JOIN codes c \
     ON c.project = i.project AND c.job = i.job AND c.tbl = i.tbl AND c.col = i.col WHERE i.project = $1";

macro_rules! sql {
    ($fmt:literal) => {
        sqlx::query(sqlx::AssertSqlSafe(format!($fmt)))
    };
}

impl Catalog {
    /// `url`: `sqlite://<path>` (created if missing) or `postgres://…`. Runs `SCHEMA`;
    /// SQLite in WAL mode with `synchronous=NORMAL` on every connection.
    pub async fn open(url: &str) -> Result<Catalog> {
        sqlx::any::install_default_drivers();
        let backend = if url.starts_with("sqlite:") {
            Backend::Sqlite
        } else {
            Backend::Postgres
        };
        let full = if backend == Backend::Sqlite && !url.contains('?') {
            format!("{url}?mode=rwc")
        } else {
            url.to_string()
        };
        let pool = match backend {
            Backend::Sqlite => AnyPoolOptions::new()
                .max_connections(32)
                .after_connect(|conn, _| {
                    Box::pin(async move {
                        for p in [
                            "PRAGMA journal_mode=WAL",
                            "PRAGMA synchronous=NORMAL",
                            "PRAGMA busy_timeout=10000",
                        ] {
                            sqlx::query(p).execute(&mut *conn).await?;
                        }
                        Ok(())
                    })
                })
                .connect(&full),
            // No ping before each use: on a node far from the database it doubles every
            // query's round trips.
            Backend::Postgres => AnyPoolOptions::new()
                .max_connections(48)
                .test_before_acquire(false)
                .connect(&full),
        }
        .await
        .map_err(err)?;
        // One round trip: a remote database answers each statement after a full RTT.
        sqlx::raw_sql(sqlx::AssertSqlSafe(SCHEMA.join(";\n")))
            .execute(&pool)
            .await
            .map_err(err)?;
        Ok(Catalog {
            url: url.to_string(),
            pool,
            backend,
            inflight: Arc::default(),
        })
    }

    /// The URL it was opened with.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// A transaction that is not synced (spec 5.54). Reads issued while one is in flight
    /// wait for it, so a reader after a reply sees what the reply implied (spec 5.52). A
    /// task must not read the catalog while it holds its own open transaction.
    pub async fn begin(&self) -> Result<CatalogTx<'_>> {
        let mut tx = self.pool.begin_with(self.begin_sql()).await.map_err(err)?;
        if self.backend == Backend::Postgres {
            sqlx::query("SET LOCAL synchronous_commit = off")
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
        let id = self.inflight.next.fetch_add(1, Ordering::Relaxed);
        self.inflight.open.lock().insert(id);
        Ok(CatalogTx {
            tx: Some(tx),
            id,
            inflight: self.inflight.clone(),
        })
    }

    /// Reserves `[upto, upto + size)` of the counter `name` in a synced transaction
    /// (`synchronous=FULL` / `synchronous_commit = on`): the `pos`, `generation`,
    /// `tombstone:<op>` and `refresh:<op>` counters (spec 5.53). Values are handed out only
    /// below the durable value, so a crash never reissues one.
    pub async fn reserve_block(&self, project: &str, name: &str, size: u64) -> Result<Range<u64>> {
        let mut guard = self.synced_conn().await?;
        let r = async {
            let mut tx = self.synced_tx(guard.conn()).await?;
            let init = "INSERT INTO counters (project, name, value) VALUES ($1, $2, 0) ON CONFLICT (project, name) DO NOTHING";
            q(init, &[project, name]).execute(&mut *tx).await.map_err(err)?;
            let add = "UPDATE counters SET value = value + $3 WHERE project = $1 AND name = $2 RETURNING value";
            let upto = u(&q(add, &[project, name]).bind(size as i64).fetch_one(&mut *tx).await.map_err(err)?, 0)?;
            tx.commit().await.map_err(err)?;
            Ok(upto - size..upto)
        }
        .await;
        guard.finish().await;
        r
    }

    // ---- reads (§2.3)

    pub async fn job(&self, project: &str, id: &str) -> Result<Option<JobRow>> {
        self.opt(
            sql!("{JOB_SELECT} WHERE project = $1 AND id = $2")
                .bind(project)
                .bind(id),
            job_row,
        )
        .await
    }

    /// The newest `limit` jobs, in submit order.
    pub async fn jobs(&self, project: &str, limit: usize) -> Result<Vec<JobRow>> {
        let q = sql!("{JOB_SELECT} WHERE project = $1 ORDER BY submitted DESC LIMIT $2");
        let mut out: Vec<JobRow> = self
            .rows(
                q.bind(project).bind(limit.min(i64::MAX as usize) as i64),
                job_row,
            )
            .await?;
        out.reverse();
        Ok(out)
    }

    pub async fn find_call(&self, project: &str, call_key: &Key) -> Result<Option<CallRow>> {
        let q = sql!(
            "{CALL_SELECT} WHERE project = $1 AND call_key = $2 ORDER BY started DESC LIMIT 1"
        );
        self.opt(q.bind(project).bind(call_key.to_hex()), call_row)
            .await
    }

    pub async fn find_view_call(
        &self,
        project: &str,
        table: &str,
        call_key: &Key,
    ) -> Result<Option<CallRow>> {
        let q = sql!(
            "{CALL_SELECT} WHERE project = $1 AND call_key = $2 AND op = $3 ORDER BY started DESC LIMIT 1"
        );
        self.opt(
            q.bind(project).bind(call_key.to_hex()).bind(table),
            call_row,
        )
        .await
    }

    /// The newest succeeded call of a call site; reads `calls_by_base` alone.
    pub async fn latest_call(&self, project: &str, base: &Key) -> Result<Option<CallRow>> {
        let q = sql!(
            "{CALL_SELECT} WHERE project = $1 AND base = $2 AND status = 'succeeded' ORDER BY finished DESC LIMIT 1"
        );
        self.opt(q.bind(project).bind(base.to_hex()), call_row)
            .await
    }

    /// The newest succeeded call of an op/view by name.
    pub async fn latest_view_call(&self, project: &str, op: &str) -> Result<Option<CallRow>> {
        let q = sql!(
            "{CALL_SELECT} WHERE project = $1 AND op = $2 AND status = 'succeeded' ORDER BY finished DESC LIMIT 1"
        );
        self.opt(q.bind(project).bind(op), call_row).await
    }

    /// Every recipe version, oldest definition first (`sql::current` picks the latest).
    pub async fn recipes(&self, project: &str) -> Result<Vec<RecipeRow>> {
        self.rows(
            sql!("{RECIPE_SELECT} WHERE project = $1 ORDER BY defined").bind(project),
            recipe_row,
        )
        .await
    }

    pub async fn ops(&self, project: &str) -> Result<Vec<OpRow>> {
        let q = q(
            "SELECT o.name, o.op_key, o.code_hash, o.packages, o.reaches, o.init, o.args, o.defined_in_job, o.doc, k.keeps FROM ops o LEFT JOIN kept k ON k.project = o.project AND k.name = o.name AND k.op_key = o.op_key WHERE o.project = $1 ORDER BY o.defined",
            &[project],
        );
        self.rows(q, |r| {
            Ok(OpRow {
                name: get(r, 0)?,
                op_key: get(r, 1)?,
                code_hash: get(r, 2)?,
                packages: get(r, 3)?,
                reaches: get(r, 4)?,
                init: get(r, 5)?,
                args: get(r, 6)?,
                defined_in_job: get(r, 7)?,
                doc: get(r, 8)?,
                keeps: get(r, 9)?,
            })
        })
        .await
    }

    pub async fn coverage(&self, project: &str) -> Result<Vec<Covered>> {
        let q = q(
            "SELECT tbl, consumer, fragment, base, digest, version, spec FROM coverage WHERE project = $1",
            &[project],
        );
        self.rows(q, |r| {
            Ok(Covered {
                table: get(r, 0)?,
                consumer: get(r, 1)?,
                fragment: FragmentRef::Id(u(r, 2)?),
                base: get(r, 3)?,
                digest: get(r, 4)?,
                version: u(r, 5)?,
                spec: serde_json::from_str(&get::<String>(r, 6)?)
                    .unwrap_or(serde_json::Value::Null),
            })
        })
        .await
    }

    pub async fn kept(&self, project: &str) -> Result<Vec<KeptRow>> {
        let q = q(
            "SELECT name, op_key, keeps FROM kept WHERE project = $1",
            &[project],
        );
        self.rows(q, |r| {
            Ok(KeptRow {
                name: get(r, 0)?,
                op_key: get(r, 1)?,
                keeps: get(r, 2)?,
            })
        })
        .await
    }

    /// A counter's durable value (`tombstone:<op>`, `refresh:<op>`), None when never raised.
    pub async fn counter(&self, project: &str, name: &str) -> Result<Option<u64>> {
        self.opt(
            q(
                "SELECT value FROM counters WHERE project = $1 AND name = $2",
                &[project, name],
            ),
            |r| u(r, 0),
        )
        .await
    }

    /// (name, store, created) of every project.
    pub async fn projects(&self) -> Result<Vec<(String, String, i64)>> {
        let q = q(
            "SELECT name, store, created FROM projects ORDER BY name",
            &[],
        );
        self.rows(q, |r| Ok((get(r, 0)?, get(r, 1)?, get(r, 2)?)))
            .await
    }

    pub async fn tables(&self, project: &str) -> Result<Vec<TableRow>> {
        self.rows(
            q(
                "SELECT name, kind, created FROM tables WHERE project = $1 ORDER BY name",
                &[project],
            ),
            table_row,
        )
        .await
    }

    pub async fn table(&self, project: &str, name: &str) -> Result<Option<TableRow>> {
        let q = q(
            "SELECT name, kind, created FROM tables WHERE project = $1 AND name = $2",
            &[project, name],
        );
        self.opt(q, table_row).await
    }

    /// `table_versions` rows in commit order, of one table or all (`fg.versions`, gc).
    pub async fn versions(&self, project: &str, table: Option<&str>) -> Result<Vec<VersionRow>> {
        let q = match table {
            Some(t) => sql!("{VERSION_SELECT} WHERE project = $1 AND tbl = $2 ORDER BY seq")
                .bind(project)
                .bind(t),
            None => sql!("{VERSION_SELECT} WHERE project = $1 ORDER BY seq").bind(project),
        };
        self.rows(q, version_row).await
    }

    /// Each table's latest recorded Lance version (restart `since`, §5.6 step 4).
    pub async fn last_versions(&self, project: &str) -> Result<BTreeMap<String, u64>> {
        let q = q(
            "SELECT tbl, max(lance_version) FROM table_versions WHERE project = $1 GROUP BY tbl",
            &[project],
        );
        self.rows(q, |r| Ok((get(r, 0)?, u(r, 1)?))).await
    }

    /// `jobs.outputs[table]` of the job (spec 5.51), then that `table_versions` row.
    pub async fn job_version(
        &self,
        project: &str,
        job: &str,
        table: &str,
    ) -> Result<Option<VersionRow>> {
        let Some(row) = self.job(project, job).await? else {
            return Ok(None);
        };
        let Some(v) = outputs_of(&row.outputs).get(table).copied() else {
            return Ok(None);
        };
        let q = sql!(
            "{VERSION_SELECT} WHERE project = $1 AND tbl = $2 AND lance_version = $3 ORDER BY seq DESC LIMIT 1"
        );
        self.opt(q.bind(project).bind(table).bind(v as i64), version_row)
            .await
    }

    /// Keys of `jobs.outputs` (drop, fail_orphans).
    pub async fn job_tables(&self, project: &str, job: &str) -> Result<Vec<String>> {
        Ok(self
            .job(project, job)
            .await?
            .map(|row| outputs_of(&row.outputs).into_keys().collect())
            .unwrap_or_default())
    }

    pub async fn calls(&self, project: &str, job: &str) -> Result<Vec<CallRow>> {
        self.rows(
            sql!("{CALL_SELECT} WHERE project = $1 AND job = $2 ORDER BY started")
                .bind(project)
                .bind(job),
            call_row,
        )
        .await
    }

    pub async fn call(&self, project: &str, id: &str) -> Result<Option<CallRow>> {
        self.opt(
            sql!("{CALL_SELECT} WHERE project = $1 AND id = $2")
                .bind(project)
                .bind(id),
            call_row,
        )
        .await
    }

    /// The newest succeeded call of an op or view.
    pub async fn last_succeeded_call(&self, project: &str, op: &str) -> Result<Option<CallRow>> {
        let q = sql!(
            "{CALL_SELECT} WHERE project = $1 AND op = $2 AND status = 'succeeded' ORDER BY started DESC LIMIT 1"
        );
        self.opt(q.bind(project).bind(op), call_row).await
    }

    pub async fn workers(&self, project: &str) -> Result<Vec<WorkerRow>> {
        let q = q(
            "SELECT name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason FROM workers WHERE project = $1 ORDER BY started",
            &[project],
        );
        self.rows(q, |r| {
            Ok(WorkerRow {
                name: get(r, 0)?,
                process: get(r, 1)?,
                host: get(r, 2)?,
                env: get(r, 3)?,
                cpu: get(r, 4)?,
                gpu: get(r, 5)?,
                memory: get(r, 6)?,
                ops: get(r, 7)?,
                transport: get(r, 8)?,
                started: get(r, 9)?,
                alive: get::<i64>(r, 10)? != 0,
                status: parsed("worker status", get(r, 11)?, WorkerStatus::parse)?,
                reason: get(r, 12)?,
            })
        })
        .await
    }

    /// Every declared code version: (worker, op, code).
    pub async fn declared_code(&self, project: &str) -> Result<Vec<(String, String, String)>> {
        self.rows(
            q(
                "SELECT worker, op, code FROM declared WHERE project = $1",
                &[project],
            ),
            three,
        )
        .await
    }

    /// The sealed value of a secret.
    pub async fn secret(&self, project: &str, name: &str) -> Result<Option<String>> {
        self.opt(
            q(
                "SELECT value FROM secrets WHERE project = $1 AND name = $2",
                &[project, name],
            ),
            first,
        )
        .await
    }

    /// Table → the organizations it is shared with (`public`: every one), sorted.
    pub async fn shares(&self, project: &str) -> Result<BTreeMap<String, Vec<String>>> {
        let q = q(
            "SELECT tbl, reader FROM shares WHERE project = $1 ORDER BY tbl, reader",
            &[project],
        );
        let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let rows: Vec<(String, String)> = self.rows(q, two).await?;
        for (t, r) in rows {
            out.entry(t).or_default().push(r);
        }
        Ok(out)
    }

    pub async fn views(&self, project: &str) -> Result<Vec<ViewRow>> {
        self.rows(
            q(
                "SELECT name, sql, params, stored FROM views WHERE project = $1 ORDER BY name",
                &[project],
            ),
            view_row,
        )
        .await
    }

    pub async fn view(&self, project: &str, name: &str) -> Result<Option<ViewRow>> {
        let q = q(
            "SELECT name, sql, params, stored FROM views WHERE project = $1 AND name = $2",
            &[project, name],
        );
        self.opt(q, view_row).await
    }

    /// Collected jobs and when (µs).
    pub async fn collected(&self, project: &str) -> Result<BTreeMap<String, i64>> {
        self.rows(
            q(
                "SELECT job, time FROM collected WHERE project = $1",
                &[project],
            ),
            two,
        )
        .await
    }

    /// Jobs that ran with `limit=`.
    pub async fn limited(&self, project: &str) -> Result<BTreeSet<String>> {
        self.rows(
            q("SELECT job FROM limited WHERE project = $1", &[project]),
            first,
        )
        .await
    }

    /// (table, column, code) a job recorded.
    pub async fn codes(&self, project: &str, job: &str) -> Result<Vec<(String, String, String)>> {
        self.rows(
            q(
                "SELECT tbl, col, code FROM codes WHERE project = $1 AND job = $2",
                &[project, job],
            ),
            three,
        )
        .await
    }

    /// (job, code) of the latest job that recorded a code for `column` of `table`.
    pub async fn latest_code(
        &self,
        project: &str,
        table: &str,
        column: &str,
    ) -> Result<Option<(String, String)>> {
        let sql = "SELECT c.job, c.code FROM codes c JOIN jobs j ON j.project = c.project AND j.id = c.job \
             WHERE c.project = $1 AND c.tbl = $2 AND c.col = $3 ORDER BY j.submitted DESC LIMIT 1";
        self.opt(q(sql, &[project, table, column]), two).await
    }

    /// All `(job, code)` pairs recorded for `(table, column)`, newest job first.
    pub async fn column_codes(
        &self,
        project: &str,
        table: &str,
        column: &str,
    ) -> Result<Vec<(String, String)>> {
        let sql = "SELECT c.job, c.code FROM codes c JOIN jobs j ON j.project = c.project AND j.id = c.job \
             WHERE c.project = $1 AND c.tbl = $2 AND c.col = $3 ORDER BY j.submitted DESC";
        self.rows(q(sql, &[project, table, column]), two).await
    }

    /// The identities jobs recorded (of one job, or all), with their code keys.
    pub async fn identities(&self, project: &str, job: Option<&str>) -> Result<Vec<Identity>> {
        let q = match job {
            Some(j) => sql!("{IDENTITY_SELECT} AND i.job = $2")
                .bind(project)
                .bind(j),
            None => sql!("{IDENTITY_SELECT}").bind(project),
        };
        self.rows(q, |r| {
            Ok(Identity {
                table: get(r, 0)?,
                part: get(r, 1)?,
                key: get(r, 2)?,
                code: get(r, 3)?,
            })
        })
        .await
    }

    /// Every other store root the project has used: (uri, store_id).
    pub async fn stores(&self, project: &str) -> Result<Vec<(String, String)>> {
        self.rows(
            q(
                "SELECT uri, store_id FROM stores WHERE project = $1 ORDER BY uri",
                &[project],
            ),
            two,
        )
        .await
    }

    /// Datasets (tables and `cache:<op>`) in another store root: name → its URI.
    pub async fn locations(&self, project: &str) -> Result<BTreeMap<String, String>> {
        self.rows(
            q(
                "SELECT name, store FROM locations WHERE project = $1",
                &[project],
            ),
            two,
        )
        .await
    }

    /// The definitions job `job` was submitted with (JSON `GraphSpec`).
    pub async fn job_graph(&self, project: &str, job: &str) -> Result<Option<Arc<str>>> {
        let q = q(
            "SELECT graph FROM job_graphs WHERE project = $1 AND job = $2",
            &[project, job],
        );
        self.opt(q, |r| Ok(get::<String>(r, 0)?.into())).await
    }

    /// A job's per-op counters (JSON), as `set_job_progress` last recorded them.
    pub async fn job_progress(&self, project: &str, job: &str) -> Result<Option<String>> {
        let q = q(
            "SELECT progress FROM job_graphs WHERE project = $1 AND job = $2",
            &[project, job],
        );
        Ok(self.opt(q, first::<Option<String>>).await?.flatten())
    }

    /// The code a job's workers run (JSON `CodeRef`).
    pub async fn job_code(&self, project: &str, job: &str) -> Result<Option<String>> {
        self.opt(
            q(
                "SELECT code FROM job_code WHERE project = $1 AND job = $2",
                &[project, job],
            ),
            first,
        )
        .await
    }

    /// When each dropped table or view was last dropped (µs).
    pub async fn drops(&self, project: &str) -> Result<BTreeMap<String, i64>> {
        self.rows(
            q(
                "SELECT name, dropped FROM drops WHERE project = $1",
                &[project],
            ),
            two,
        )
        .await
    }

    /// The tables kept in machines' disk caches (`disk_cache=`).
    pub async fn disk_cached(&self, project: &str) -> Result<BTreeSet<String>> {
        self.rows(
            q(
                "SELECT name FROM disk_cached WHERE project = $1",
                &[project],
            ),
            first,
        )
        .await
    }

    /// Table and view `doc=` strings.
    pub async fn table_docs(&self, project: &str) -> Result<BTreeMap<String, String>> {
        self.rows(
            q(
                "SELECT name, doc FROM table_docs WHERE project = $1",
                &[project],
            ),
            two,
        )
        .await
    }

    /// The current sources of `table`, in rank order.
    pub async fn sources(&self, project: &str, table: &str) -> Result<Vec<SourceRow>> {
        let q = q(
            "SELECT name, rank, input, job FROM sources WHERE project = $1 AND tbl = $2 AND state = 'current' ORDER BY rank",
            &[project, table],
        );
        self.rows(q, |r| {
            let input = get::<Option<String>>(r, 2)?.unwrap_or_default();
            Ok(SourceRow {
                name: get(r, 0)?,
                rank: get(r, 1)?,
                input,
                job: get(r, 3)?,
            })
        })
        .await
    }

    /// The jobs that committed `table`'s rows, newest first, ending at the first complete
    /// job that computed them (kept, `S/catalog/db.rs:731`).
    // plan gap: today's `writers(table, parts)` answered per part ("" rows, else a column);
    // the planned signature has no parts, so this answers the rows part ("").
    pub async fn writers(&self, project: &str, table: &str) -> Result<Vec<Writer>> {
        self.writers_of(project, table, "").await
    }

    pub async fn writers_of(&self, project: &str, table: &str, part: &str) -> Result<Vec<Writer>> {
        let mut out: Vec<Writer> = Vec::new();
        let versions = self.versions(project, Some(table)).await?;
        for v in versions.iter().rev().filter(|v| v.kind == VersionKind::Job) {
            if !part.is_empty() && !v.columns.is_empty() && !v.columns.iter().any(|c| c == part) {
                continue;
            }
            for job in &v.jobs {
                if out.iter().any(|w| &w.job == job) {
                    continue;
                }
                let w = self.writer(project, job, table, part).await?;
                if !part.is_empty() && w.code == WriterCode::NotComputed {
                    continue;
                }
                let end = w.complete && w.code != WriterCode::NotComputed;
                out.push(w);
                if end {
                    return Ok(out);
                }
            }
        }
        Ok(out)
    }

    pub async fn leases(&self, project: &str, job: &str) -> Result<Vec<LeaseRow>> {
        let q = q(
            "SELECT job, generation, node, sets, status, started, finished FROM leases WHERE project = $1 AND job = $2 ORDER BY generation",
            &[project, job],
        );
        self.rows(q, |r| {
            Ok(LeaseRow {
                job: get(r, 0)?,
                generation: u(r, 1)?,
                node: get(r, 2)?,
                sets: get(r, 3)?,
                status: get(r, 4)?,
                started: get(r, 5)?,
                finished: get(r, 6)?,
            })
        })
        .await
    }

    /// When data was first recorded under call base `base`: a column recipe or a call.
    pub async fn base_first_used(&self, project: &str, base: &str) -> Result<Option<i64>> {
        let q = q(
            "SELECT MIN(t) FROM (SELECT defined AS t FROM recipes WHERE project = $1 AND version = $2 UNION ALL SELECT started AS t FROM calls WHERE project = $1 AND base = $2) AS used",
            &[project, base],
        );
        Ok(self.opt(q, first::<Option<i64>>).await?.flatten())
    }

    /// When op `name` with key `op_key` last ran.
    pub async fn op_defined(&self, project: &str, name: &str, op_key: &str) -> Result<Option<i64>> {
        let q = q(
            "SELECT defined FROM ops WHERE project = $1 AND name = $2 AND op_key = $3",
            &[project, name, op_key],
        );
        self.opt(q, first).await
    }

    /// `jobs.inputs` (JSON) of each running job, for `collect` (spec 5.60).
    pub async fn running_inputs(&self, project: &str) -> Result<Vec<String>> {
        self.rows(
            q(
                "SELECT inputs FROM jobs WHERE project = $1 AND status IN ('queued', 'running')",
                &[project],
            ),
            first,
        )
        .await
    }

    /// `calls.cursor` of calls whose status is `running` or whose job is running (spec 5.60).
    pub async fn running_cursors(&self, project: &str) -> Result<Vec<String>> {
        let sql = "SELECT c.cursor FROM calls c LEFT JOIN jobs j ON j.project = c.project AND j.id = c.job \
             WHERE c.project = $1 AND c.cursor IS NOT NULL AND (c.status = 'running' OR j.status IN ('queued', 'running'))";
        self.rows(q(sql, &[project]), first).await
    }

    /// (table, v) of every `calls` row whose `cursor` is `{"version": v}` (spec 6.41).
    pub async fn cursor_versions(&self, project: &str) -> Result<Vec<(String, u64)>> {
        let q = q(
            "SELECT c.tbl, c.cursor FROM calls c JOIN jobs j ON j.project = c.project AND j.id = c.job WHERE c.project = $1 AND c.tbl IS NOT NULL AND c.cursor IS NOT NULL AND (j.pinned != 0 OR j.status IN ('queued', 'running'))",
            &[project],
        );
        let rows: Vec<(String, String)> = self.rows(q, two).await?;
        Ok(rows
            .into_iter()
            .filter_map(|(t, c)| {
                Some((
                    t,
                    serde_json::from_str::<serde_json::Value>(&c)
                        .ok()?
                        .get("version")?
                        .as_u64()?,
                ))
            })
            .collect())
    }

    /// The jobs whose catalog status is `running` (spec 6.32 step 3).
    pub async fn running_jobs(&self, project: &str) -> Result<Vec<JobRow>> {
        self.rows(
            sql!("{JOB_SELECT} WHERE project = $1 AND status IN ('queued', 'running') ORDER BY submitted")
                .bind(project),
            job_row,
        )
        .await
    }

    /// The project's partition count (spec 6.30), the `counters` row `partitions`: `wanted`
    /// is stored when none is (else 1024), a different stored value is refused.
    pub async fn partitions(&self, project: &str, wanted: Option<u32>) -> Result<u32> {
        if let Some(have) = self.counter(project, "partitions").await? {
            let have = have as u32;
            if let Some(want) = wanted
                && want != have
            {
                return Err(Error::Definition(format!(
                    "project {project:?} has {have} partitions; the partition count is fixed when a project is created (asked for {want})"
                )));
            }
            return Ok(have);
        }
        let want = wanted.unwrap_or(1024);
        if !want.is_power_of_two() || want > fg_core::PART_SPACE {
            let space = fg_core::PART_SPACE;
            return Err(Error::Definition(format!(
                "partition count {want} must be a power of two up to {space}"
            )));
        }
        let mut guard = self.synced_conn().await?;
        let r = async {
            let mut tx = self.synced_tx(guard.conn()).await?;
            let init = "INSERT INTO counters (project, name, value) VALUES ($1, 'partitions', $2) ON CONFLICT (project, name) DO NOTHING";
            q(init, &[project]).bind(want as i64).execute(&mut *tx).await.map_err(err)?;
            tx.commit().await.map_err(err)
        }
        .await;
        guard.finish().await;
        r?;
        Box::pin(self.partitions(project, Some(want))).await
    }

    // ---- private

    /// Waits until every transaction in flight at its start has ended (spec 5.52).
    async fn wait_inflight(&self) {
        let snap: Vec<u64> = self.inflight.open.lock().iter().copied().collect();
        while !snap.is_empty() {
            let notified = self.inflight.done.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !snap.iter().any(|i| self.inflight.open.lock().contains(i)) {
                return;
            }
            notified.await;
        }
    }

    async fn rows<T, C: FromIterator<T>>(
        &self,
        q: Q,
        f: impl Fn(&AnyRow) -> Result<T>,
    ) -> Result<C> {
        self.wait_inflight().await;
        q.fetch_all(&self.pool)
            .await
            .map_err(err)?
            .iter()
            .map(f)
            .collect()
    }

    async fn opt<T>(&self, q: Q, f: impl Fn(&AnyRow) -> Result<T>) -> Result<Option<T>> {
        self.wait_inflight().await;
        q.fetch_optional(&self.pool)
            .await
            .map_err(err)?
            .as_ref()
            .map(f)
            .transpose()
    }

    fn begin_sql(&self) -> &'static str {
        if self.backend == Backend::Sqlite {
            "BEGIN IMMEDIATE"
        } else {
            "BEGIN"
        }
    }

    /// A connection for a synced transaction (spec 5.53) guarded by [`SyncedGuard`] so
    /// SQLite's `synchronous=NORMAL` is always restored even if the future is cancelled.
    async fn synced_conn(&self) -> Result<SyncedGuard> {
        let mut conn = self.pool.acquire().await.map_err(err)?;
        if self.backend == Backend::Sqlite {
            sqlx::query("PRAGMA synchronous=FULL")
                .execute(&mut *conn)
                .await
                .map_err(err)?;
        }
        Ok(SyncedGuard {
            conn: Some(conn),
            backend: self.backend,
        })
    }

    async fn synced_tx<'c>(
        &self,
        conn: &'c mut PoolConnection<Any>,
    ) -> Result<sqlx::Transaction<'c, Any>> {
        let c: &'c mut AnyConnection = conn;
        let mut tx = sqlx::Connection::begin_with(c, self.begin_sql())
            .await
            .map_err(err)?;
        if self.backend == Backend::Postgres {
            sqlx::query("SET LOCAL synchronous_commit = on")
                .execute(&mut *tx)
                .await
                .map_err(err)?;
        }
        Ok(tx)
    }

    async fn writer(&self, project: &str, job: &str, table: &str, part: &str) -> Result<Writer> {
        let sql =
            "SELECT code FROM codes WHERE project = $1 AND job = $2 AND tbl = $3 AND col = $4";
        let code = match self
            .opt(q(sql, &[project, job, table, part]), first::<String>)
            .await?
        {
            Some(c) => WriterCode::Recorded(c),
            None => match self
                .opt(
                    q(
                        "SELECT 1 FROM codes WHERE project = $1 AND job = $2",
                        &[project, job],
                    ),
                    |_| Ok(()),
                )
                .await?
            {
                Some(()) => WriterCode::NotComputed,
                None => WriterCode::Unrecorded,
            },
        };
        let status = self.job(project, job).await?.map(|j| j.status);
        let limited = self.limited(project).await?.contains(job);
        let complete = matches!(status.as_deref(), Some("succeeded" | "partial"));
        Ok(Writer {
            job: job.to_string(),
            complete,
            code,
            limited,
        })
    }
}

/// RAII guard restoring SQLite `PRAGMA synchronous=NORMAL` on both normal completion and
/// future cancellation so no pooled connection is left stuck in `synchronous=FULL`.
struct SyncedGuard {
    conn: Option<PoolConnection<Any>>,
    backend: Backend,
}

impl SyncedGuard {
    fn conn(&mut self) -> &mut PoolConnection<Any> {
        self.conn.as_mut().expect("synced connection open")
    }

    async fn finish(mut self) {
        if let Some(mut conn) = self.conn.take()
            && self.backend == Backend::Sqlite
        {
            let c: &mut AnyConnection = &mut conn;
            if let Err(e) = sqlx::query("PRAGMA synchronous=NORMAL").execute(c).await {
                tracing::warn!("catalog: resetting synchronous=NORMAL: {e}");
                let _ = conn.detach();
            }
        }
    }
}

impl Drop for SyncedGuard {
    fn drop(&mut self) {
        let Some(mut conn) = self.conn.take() else {
            return;
        };
        if self.backend != Backend::Sqlite {
            return;
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move {
                let c: &mut AnyConnection = &mut conn;
                if let Err(e) = sqlx::query("PRAGMA synchronous=NORMAL").execute(c).await {
                    tracing::warn!("catalog: resetting synchronous=NORMAL on drop: {e}");
                    let _ = conn.detach();
                }
            });
        } else {
            let _ = conn.detach();
        }
    }
}

/// table → version of a `jobs.outputs` JSON object.
fn outputs_of(outputs: &str) -> BTreeMap<String, u64> {
    let v: serde_json::Value = serde_json::from_str(outputs).unwrap_or_default();
    let m = v.as_object().into_iter().flatten();
    m.filter_map(|(k, v)| Some((k.clone(), v.as_u64()?)))
        .collect()
}

impl CatalogTx<'_> {
    fn c(&mut self) -> &mut AnyConnection {
        self.tx.as_mut().expect("an open catalog transaction")
    }

    async fn run(&mut self, q: Q) -> Result<u64> {
        Ok(q.execute(self.c()).await.map_err(err)?.rows_affected())
    }

    async fn exec(&mut self, sql: &'static str, args: &[&str]) -> Result<()> {
        self.run(q(sql, args)).await.map(drop)
    }

    // plan gap: `insert_job`, `define_recipe` and `record_op` take `project` first, as every
    // other write: the row types carry no project and the catalog is one per server.
    pub async fn insert_job(&mut self, project: &str, row: &JobRow) -> Result<()> {
        let r = row;
        let q = q("INSERT INTO jobs (project, id, name, status, submitted, started, finished, git_commit, git_dirty_hash, client_host, targets, pinned, inputs, outputs, error, bundle) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)", &[project, &r.id])
            .bind(r.name.clone()).bind(r.status.clone()).bind(r.submitted).bind(r.started).bind(r.finished).bind(r.git_commit.clone()).bind(r.git_dirty_hash.clone())
            .bind(r.client_host.clone()).bind(r.targets.clone()).bind(r.pinned as i64).bind(r.inputs.clone())
            .bind(r.outputs.clone()).bind(r.error.clone()).bind(r.bundle.clone());
        self.run(q).await.map(drop)
    }

    /// A cancel wins over a later `succeeded` or `partial` (spec 5.51).
    pub async fn set_job_status(
        &mut self,
        project: &str,
        job: &str,
        status: &str,
        error: Option<&str>,
    ) -> Result<()> {
        let now = now_micros();
        let (started, finished) = match status {
            "running" => (Some(now), None),
            "succeeded" | "partial" | "failed" | "cancelled" => (None, Some(now)),
            _ => (None, None),
        };
        let q = q(
            "UPDATE jobs SET status = $3, started = COALESCE(started, $4), finished = COALESCE($5, finished), error = COALESCE($6, error) WHERE project = $1 AND id = $2 AND NOT (status = 'cancelled' AND $3 IN ('succeeded', 'partial'))",
            &[project, job, status],
        );
        self.run(q.bind(started).bind(finished).bind(error))
            .await
            .map(drop)
    }

    /// Upserts by id. `started` is the time of the first record of the call.
    pub async fn record_calls(&mut self, project: &str, calls: &[CallRecord]) -> Result<()> {
        let now = now_micros();
        for c in calls {
            let finished = (c.status != CallStatus::Running).then_some(now);
            let q = q("INSERT INTO calls (project, id, job, op, call_key, tbl, status, rows_out, result_blob, cursor, started, finished, base) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
                     ON CONFLICT (project, id) DO UPDATE SET status = excluded.status, rows_out = excluded.rows_out, result_blob = excluded.result_blob, cursor = excluded.cursor, finished = excluded.finished", &[project, &c.id, &c.job_id, &c.op, &c.call_key.to_hex()])
                .bind(c.table.clone()).bind(c.status.as_str()).bind(c.rows_out as i64).bind(c.result_blob.clone())
                .bind(c.cursor.clone()).bind(now).bind(finished).bind(c.base.map(|b| b.to_hex()));
            self.run(q).await?;
        }
        Ok(())
    }

    /// One row per coordinator commit of every kind (spec 5.51); `seq` is assigned here from
    /// the `commit` counter, the passed value is ignored.
    pub async fn record_versions(&mut self, project: &str, rows: &[VersionRow]) -> Result<()> {
        for r in rows {
            self.exec("INSERT INTO counters (project, name, value) VALUES ($1, 'commit', 0) ON CONFLICT (project, name) DO NOTHING", &[project]).await?;
            let next = q(
                "UPDATE counters SET value = value + 1 WHERE project = $1 AND name = 'commit' RETURNING value",
                &[project],
            );
            let seq: i64 = get(&next.fetch_one(self.c()).await.map_err(err)?, 0)?;
            let q = q("INSERT INTO table_versions (project, tbl, seq, lance_version, jobs, rows, time, columns, files, kind, manifest_size) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)", &[project, &r.table])
                .bind(seq).bind(r.version as i64).bind(json(&r.jobs)).bind(r.rows as i64).bind(r.time)
                .bind(json(&r.columns)).bind(json(&r.files)).bind(r.kind.as_str()).bind(r.manifest_size as i64);
            self.run(q).await?;
        }
        Ok(())
    }

    /// A row replaces only one taken at an older version. Rows name Lance fragment ids
    /// (spec 5.36: `Job` refs are resolved before coverage applies).
    pub async fn record_coverage(&mut self, project: &str, rows: &[Covered]) -> Result<()> {
        for r in rows {
            let FragmentRef::Id(fragment) = r.fragment else {
                let (t, c, f) = (&r.table, &r.consumer, &r.fragment);
                return Err(Error::Catalog(format!(
                    "coverage row of {t} for {c} names an unresolved fragment {f:?}"
                )));
            };
            let q = q("INSERT INTO coverage (project, tbl, consumer, fragment, base, digest, version, spec) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (project, tbl, consumer, fragment) DO UPDATE SET base = excluded.base, digest = excluded.digest, version = excluded.version, spec = excluded.spec WHERE excluded.version >= coverage.version", &[project, &r.table, &r.consumer])
                .bind(fragment as i64).bind(r.base.clone()).bind(r.digest.clone()).bind(r.version as i64).bind(json(&r.spec));
            self.run(q).await?;
        }
        Ok(())
    }

    /// Makes the row's version the column's current recipe; defining an earlier version
    /// again makes it current again.
    pub async fn define_recipe(&mut self, project: &str, row: &RecipeRow) -> Result<()> {
        let defined = if row.defined > 0 {
            row.defined
        } else {
            now_micros()
        };
        let q = q(
            "INSERT INTO recipes (project, table_name, column_name, op_key, version, job, defined) VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT (project, table_name, column_name, version) DO UPDATE SET op_key = excluded.op_key, job = excluded.job, defined = excluded.defined",
            &[
                project,
                &row.table_name,
                &row.column,
                &row.op_key,
                &row.version,
            ],
        );
        self.run(q.bind(row.job.clone()).bind(defined))
            .await
            .map(drop)
    }

    pub async fn record_op(&mut self, project: &str, row: &OpRow) -> Result<()> {
        let r = row;
        let q = q(
            "INSERT INTO ops (project, name, op_key, code_hash, packages, reaches, init, args, defined_in_job, doc, defined) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (project, name, op_key) DO UPDATE SET defined = excluded.defined",
            &[
                project,
                &r.name,
                &r.op_key,
                &r.code_hash,
                &r.packages,
                &r.reaches,
                &r.init,
                &r.args,
            ],
        );
        self.run(
            q.bind(r.defined_in_job.clone())
                .bind(r.doc.clone())
                .bind(now_micros()),
        )
        .await
        .map(drop)
    }

    pub async fn commit(mut self) -> Result<()> {
        let tx = self.tx.take().expect("an open catalog transaction");
        let r = tx.commit().await.map_err(err);
        self.inflight.finish(self.id);
        r
    }

    pub async fn ensure_project(&mut self, name: &str, store: &str) -> Result<()> {
        let q = q(
            "INSERT INTO projects (name, store, created) VALUES ($1, $2, $3) ON CONFLICT (name) DO NOTHING",
            &[name, store],
        );
        self.run(q.bind(now_micros())).await.map(drop)
    }

    /// `fg project rm`: every row of the project.
    pub async fn forget_project(&mut self, project: &str) -> Result<()> {
        for t in [
            "counters",
            "tables",
            "table_versions",
            "recipes",
            "ops",
            "jobs",
            "calls",
            "workers",
            "secrets",
            "shares",
            "views",
            "leases",
            "collected",
            "limited",
            "codes",
            "identities",
            "stores",
            "locations",
            "job_graphs",
            "job_code",
            "drops",
            "disk_cached",
            "sources",
            "kept",
            "coverage",
            "declared",
        ] {
            self.run(sql!("DELETE FROM {t} WHERE project = $1").bind(project))
                .await?;
        }
        self.exec("DELETE FROM projects WHERE name = $1", &[project])
            .await
    }

    pub async fn ensure_table(&mut self, project: &str, name: &str, kind: TableKind) -> Result<()> {
        let q = q(
            "INSERT INTO tables (project, name, kind, created) VALUES ($1, $2, $3, $4) ON CONFLICT (project, name) DO UPDATE SET kind = excluded.kind",
            &[project, name, kind.as_str()],
        );
        self.run(q.bind(now_micros())).await.map(drop)
    }

    /// Records that `p.drop` removed the table or view `name` now (a `drops` row)
    /// and removes its current definition from `tables` and `views`.
    pub async fn drop_table(&mut self, project: &str, name: &str) -> Result<()> {
        let q = q(
            "INSERT INTO drops (project, name, dropped) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET dropped = excluded.dropped",
            &[project, name],
        );
        self.run(q.bind(now_micros())).await?;
        for sql in [
            "DELETE FROM tables WHERE project = $1 AND name = $2",
            "DELETE FROM views WHERE project = $1 AND name = $2",
            "DELETE FROM table_docs WHERE project = $1 AND name = $2",
            "DELETE FROM disk_cached WHERE project = $1 AND name = $2",
        ] {
            self.exec(sql, &[project, name]).await?;
        }
        Ok(())
    }

    /// Forgets the coverage of `consumers` of `table`, or all of the table's.
    pub async fn remove_coverage(
        &mut self,
        project: &str,
        table: &str,
        consumers: Option<&[String]>,
    ) -> Result<()> {
        let Some(cs) = consumers else {
            return self
                .exec(
                    "DELETE FROM coverage WHERE project = $1 AND tbl = $2",
                    &[project, table],
                )
                .await;
        };
        for c in cs {
            self.exec(
                "DELETE FROM coverage WHERE project = $1 AND tbl = $2 AND consumer = $3",
                &[project, table, c],
            )
            .await?;
        }
        Ok(())
    }

    pub async fn set_job_inputs(&mut self, project: &str, job: &str, inputs: &str) -> Result<()> {
        self.exec(
            "UPDATE jobs SET inputs = $3 WHERE project = $1 AND id = $2",
            &[project, job, inputs],
        )
        .await
    }

    /// `jobs.outputs` JSON (table → the job's last version there), in the job's end
    /// transaction (spec 6.23) and by recovery (spec 6.33).
    pub async fn set_job_outputs(&mut self, project: &str, job: &str, outputs: &str) -> Result<()> {
        self.exec(
            "UPDATE jobs SET outputs = $3 WHERE project = $1 AND id = $2",
            &[project, job, outputs],
        )
        .await
    }

    pub async fn set_job_graph(&mut self, project: &str, job: &str, graph: &str) -> Result<()> {
        let sql = "INSERT INTO job_graphs (project, job, graph) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO UPDATE SET graph = excluded.graph";
        self.exec(sql, &[project, job, graph]).await
    }

    pub async fn set_job_progress(
        &mut self,
        project: &str,
        job: &str,
        progress: &str,
    ) -> Result<()> {
        self.exec(
            "UPDATE job_graphs SET progress = $3 WHERE project = $1 AND job = $2",
            &[project, job, progress],
        )
        .await
    }

    pub async fn set_job_code(&mut self, project: &str, job: &str, code: &str) -> Result<()> {
        let sql = "INSERT INTO job_code (project, job, code) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO UPDATE SET code = excluded.code";
        self.exec(sql, &[project, job, code]).await
    }

    pub async fn pin_job(&mut self, project: &str, job: &str) -> Result<()> {
        match self
            .run(q(
                "UPDATE jobs SET pinned = 1 WHERE project = $1 AND id = $2",
                &[project, job],
            ))
            .await?
        {
            0 => Err(Error::NotFound(format!("job {job}"))),
            _ => Ok(()),
        }
    }

    /// Records that gc removed the versions of a job: reading them is `VersionGone`.
    pub async fn mark_collected(&mut self, project: &str, job: &str) -> Result<()> {
        let q = q(
            "INSERT INTO collected (project, job, time) VALUES ($1, $2, $3) ON CONFLICT (project, job) DO NOTHING",
            &[project, job],
        );
        self.run(q.bind(now_micros())).await.map(drop)
    }

    pub async fn mark_limited(&mut self, project: &str, job: &str) -> Result<()> {
        self.exec(
            "INSERT INTO limited (project, job) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            &[project, job],
        )
        .await
    }

    /// Removes the history of `jobs`: their rows in `jobs` and every table that records
    /// something per job.
    pub async fn forget_jobs(&mut self, project: &str, jobs: &[String]) -> Result<()> {
        for job in jobs {
            for t in [
                "calls",
                "leases",
                "codes",
                "identities",
                "limited",
                "job_graphs",
                "job_code",
            ] {
                self.run(
                    sql!("DELETE FROM {t} WHERE project = $1 AND job = $2")
                        .bind(project)
                        .bind(job.clone()),
                )
                .await?;
            }
            self.exec(
                "DELETE FROM jobs WHERE project = $1 AND id = $2",
                &[project, job],
            )
            .await?;
        }
        Ok(())
    }

    /// Removes recorded op versions (name, op_key).
    pub async fn forget_ops(&mut self, project: &str, ops: &[(String, String)]) -> Result<()> {
        for (name, key) in ops {
            self.exec(
                "DELETE FROM ops WHERE project = $1 AND name = $2 AND op_key = $3",
                &[project, name, key],
            )
            .await?;
            self.exec(
                "DELETE FROM kept WHERE project = $1 AND name = $2 AND op_key = $3",
                &[project, name, key],
            )
            .await?;
        }
        Ok(())
    }

    /// Removes recipe versions (table, column, version).
    pub async fn forget_recipes(
        &mut self,
        project: &str,
        recipes: &[(String, String, String)],
    ) -> Result<()> {
        let sql = "DELETE FROM recipes WHERE project = $1 AND table_name = $2 AND column_name = $3 AND version = $4";
        for (table, column, version) in recipes {
            self.exec(sql, &[project, table, column, version]).await?;
        }
        Ok(())
    }

    /// The constant arguments of an op's calls in the newest job that ran it.
    pub async fn set_op_args(
        &mut self,
        project: &str,
        name: &str,
        op_key: &str,
        args: &str,
    ) -> Result<()> {
        let sql = "UPDATE ops SET args = $4 WHERE project = $1 AND name = $2 AND op_key = $3";
        self.exec(sql, &[project, name, op_key, args]).await
    }

    /// Op `name` with code `op_key` uses the cells of op key `keeps` (`keep=`).
    pub async fn keep_cells(
        &mut self,
        project: &str,
        name: &str,
        op_key: &str,
        keeps: &str,
    ) -> Result<()> {
        let sql = "INSERT INTO kept (project, name, op_key, keeps) VALUES ($1, $2, $3, $4) ON CONFLICT (project, name, op_key) DO UPDATE SET keeps = excluded.keeps";
        self.exec(sql, &[project, name, op_key, keeps]).await
    }

    /// The node identities and code keys a job planned for the tables its listed nodes write.
    pub async fn record_identities(
        &mut self,
        project: &str,
        job: &str,
        ids: &[Identity],
    ) -> Result<()> {
        let sql = "INSERT INTO identities (project, job, tbl, col, key) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (project, job, tbl, col) DO UPDATE SET key = excluded.key";
        for i in ids {
            self.exec(sql, &[project, job, &i.table, &i.part, &i.key])
                .await?;
        }
        let codes: Vec<(String, String, String)> = ids
            .iter()
            .map(|i| (i.table.clone(), i.part.clone(), i.code.clone()))
            .collect();
        self.record_codes(project, job, &codes).await
    }

    /// (table, column, code) a job computed; a recorded one stays.
    pub async fn record_codes(
        &mut self,
        project: &str,
        job: &str,
        codes: &[(String, String, String)],
    ) -> Result<()> {
        let sql = "INSERT INTO codes (project, job, tbl, col, code) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING";
        for (t, c, code) in codes {
            self.exec(sql, &[project, job, t, c, code]).await?;
        }
        Ok(())
    }

    pub async fn define_view(&mut self, project: &str, v: &ViewRow) -> Result<()> {
        let q = q(
            "INSERT INTO views (project, name, sql, params, stored) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (project, name) DO UPDATE SET sql = excluded.sql, params = excluded.params, stored = excluded.stored",
            &[project, &v.name, &v.sql, &v.params],
        );
        self.run(q.bind(i64::from(v.stored))).await.map(drop)
    }

    /// Records `row` as the current source `row.name` of `table` at `row.rank`.
    pub async fn define_source(
        &mut self,
        project: &str,
        table: &str,
        row: &SourceRow,
    ) -> Result<()> {
        let q = q(
            "INSERT INTO sources (project, tbl, name, rank, input, job, state) VALUES ($1, $2, $3, $4, $5, $6, 'current') ON CONFLICT (project, tbl, rank) DO UPDATE SET name = excluded.name, input = excluded.input, job = excluded.job, state = 'current'",
            &[project, table, &row.name],
        );
        self.run(
            q.bind(row.rank)
                .bind(row.input.clone())
                .bind(row.job.clone()),
        )
        .await
        .map(drop)
    }

    /// Removes source `name` of `table` (`del t.sources[name]`); whether it was current.
    pub async fn delete_source(&mut self, project: &str, table: &str, name: &str) -> Result<bool> {
        let sql = "UPDATE sources SET state = 'deleted' WHERE project = $1 AND tbl = $2 AND name = $3 AND state = 'current'";
        Ok(self.run(q(sql, &[project, table, name])).await? > 0)
    }

    /// Keeps `name` in the store root at `uri`; None: in the project's store.
    pub async fn set_location(
        &mut self,
        project: &str,
        name: &str,
        uri: Option<&str>,
    ) -> Result<()> {
        match uri {
            Some(u) => self.exec("INSERT INTO locations (project, name, store) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET store = excluded.store", &[project, name, u]).await,
            None => self.exec("DELETE FROM locations WHERE project = $1 AND name = $2", &[project, name]).await,
        }
    }

    pub async fn set_disk_cached(&mut self, project: &str, name: &str, kept: bool) -> Result<()> {
        let sql = match kept {
            true => {
                "INSERT INTO disk_cached (project, name) VALUES ($1, $2) ON CONFLICT (project, name) DO NOTHING"
            }
            false => "DELETE FROM disk_cached WHERE project = $1 AND name = $2",
        };
        self.exec(sql, &[project, name]).await
    }

    pub async fn set_table_doc(&mut self, project: &str, name: &str, doc: &str) -> Result<()> {
        self.exec(
            "INSERT INTO table_docs (project, name, doc) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET doc = excluded.doc",
            &[project, name, doc],
        )
        .await
    }

    pub async fn rename_column(
        &mut self,
        project: &str,
        table: &str,
        old: &str,
        new: &str,
    ) -> Result<()> {
        for sql in [
            "DELETE FROM coverage WHERE project = $1 AND tbl = $2 AND consumer = $3",
            "DELETE FROM codes WHERE project = $1 AND tbl = $2 AND col = $3",
            "DELETE FROM identities WHERE project = $1 AND tbl = $2 AND col = $3",
        ] {
            self.exec(sql, &[project, table, new]).await?;
        }
        for sql in [
            "UPDATE coverage SET consumer = $4 WHERE project = $1 AND tbl = $2 AND consumer = $3",
            "UPDATE codes SET col = $4 WHERE project = $1 AND tbl = $2 AND col = $3",
            "UPDATE identities SET col = $4 WHERE project = $1 AND tbl = $2 AND col = $3",
        ] {
            self.exec(sql, &[project, table, old, new]).await?;
        }
        Ok(())
    }

    pub async fn rename_table(
        &mut self,
        project: &str,
        old: &str,
        new: &str,
    ) -> Result<()> {
        for sql in [
            "DELETE FROM drops WHERE project = $1 AND name = $2",
            "DELETE FROM tables WHERE project = $1 AND name = $2",
            "DELETE FROM views WHERE project = $1 AND name = $2",
            "DELETE FROM recipes WHERE project = $1 AND table_name = $2",
            "DELETE FROM locations WHERE project = $1 AND name = $2",
            "DELETE FROM disk_cached WHERE project = $1 AND name = $2",
            "DELETE FROM table_docs WHERE project = $1 AND name = $2",
            "DELETE FROM shares WHERE project = $1 AND tbl = $2",
            "DELETE FROM sources WHERE project = $1 AND tbl = $2",
            "DELETE FROM coverage WHERE project = $1 AND tbl = $2",
            "DELETE FROM codes WHERE project = $1 AND tbl = $2",
            "DELETE FROM identities WHERE project = $1 AND tbl = $2",
        ] {
            self.exec(sql, &[project, new]).await?;
        }
        for sql in [
            "UPDATE tables SET name = $3 WHERE project = $1 AND name = $2",
            "UPDATE table_versions SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE recipes SET table_name = $3 WHERE project = $1 AND table_name = $2",
            "UPDATE views SET name = $3 WHERE project = $1 AND name = $2",
            "UPDATE shares SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE sources SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE coverage SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE codes SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE identities SET tbl = $3 WHERE project = $1 AND tbl = $2",
            "UPDATE locations SET name = $3 WHERE project = $1 AND name = $2",
            "UPDATE disk_cached SET name = $3 WHERE project = $1 AND name = $2",
            "UPDATE table_docs SET name = $3 WHERE project = $1 AND name = $2",
            "UPDATE calls SET tbl = $3 WHERE project = $1 AND tbl = $2",
        ] {
            self.exec(sql, &[project, old, new]).await?;
        }
        self.exec(
            "DELETE FROM drops WHERE project = $1 AND name = $2",
            &[project, old],
        )
        .await
    }

    pub async fn record_store(&mut self, project: &str, uri: &str, store_id: &str) -> Result<()> {
        let sql = "INSERT INTO stores (project, uri, store_id) VALUES ($1, $2, $3) ON CONFLICT (project, uri) DO NOTHING";
        self.exec(sql, &[project, uri, store_id]).await
    }

    pub async fn upsert_worker(&mut self, project: &str, w: &WorkerRow) -> Result<()> {
        let q = q("INSERT INTO workers (project, name, process, host, env, cpu, gpu, memory, ops, transport, started, alive, status, reason) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) \
                     ON CONFLICT (project, name, process) DO UPDATE SET alive = excluded.alive, ops = excluded.ops, transport = excluded.transport, status = excluded.status, reason = excluded.reason", &[project, &w.name, &w.process, &w.host])
            .bind(w.env.clone()).bind(w.cpu).bind(w.gpu).bind(w.memory.clone()).bind(w.ops.clone()).bind(w.transport.clone()).bind(w.started)
            .bind(w.alive as i64).bind(w.status.as_str()).bind(w.reason.clone());
        self.run(q).await.map(drop)
    }

    /// Removes the exited workers started before `before` (µs); how many.
    pub async fn forget_workers(&mut self, project: &str, before: i64) -> Result<u64> {
        let sql = "DELETE FROM workers WHERE project = $1 AND status = 'exited' AND started < $2";
        self.run(q(sql, &[project]).bind(before)).await
    }

    /// The code version a worker in another language declared for each op it serves.
    pub async fn declare_code(
        &mut self,
        project: &str,
        worker: &str,
        code: &BTreeMap<String, String>,
    ) -> Result<()> {
        let sql = "INSERT INTO declared (project, worker, op, code) VALUES ($1, $2, $3, $4) ON CONFLICT (project, worker, op) DO UPDATE SET code = excluded.code";
        for (op, version) in code {
            self.exec(sql, &[project, worker, op, version]).await?;
        }
        Ok(())
    }

    pub async fn set_secret(&mut self, project: &str, name: &str, value: &str) -> Result<()> {
        let sql = "INSERT INTO secrets (project, name, value) VALUES ($1, $2, $3) ON CONFLICT (project, name) DO UPDATE SET value = excluded.value";
        self.exec(sql, &[project, name, value]).await
    }

    /// Removes a secret; whether it existed.
    pub async fn remove_secret(&mut self, project: &str, name: &str) -> Result<bool> {
        Ok(self
            .run(q(
                "DELETE FROM secrets WHERE project = $1 AND name = $2",
                &[project, name],
            ))
            .await?
            > 0)
    }

    /// Lets organization `reader` (or `public`) read `table` (`fg share`).
    pub async fn share(&mut self, project: &str, table: &str, reader: &str) -> Result<()> {
        let sql = "INSERT INTO shares (project, tbl, reader) VALUES ($1, $2, $3) ON CONFLICT (project, tbl, reader) DO NOTHING";
        self.exec(sql, &[project, table, reader]).await
    }

    pub async fn unshare(&mut self, project: &str, table: &str, reader: &str) -> Result<()> {
        self.exec(
            "DELETE FROM shares WHERE project = $1 AND tbl = $2 AND reader = $3",
            &[project, table, reader],
        )
        .await
    }

    /// Upserts by (project, generation), off the path: a lease's row at `running`, then its
    /// status (`done`, `moved`, `cancelled`) and `finished` (spec 5.51).
    pub async fn record_leases(&mut self, project: &str, rows: &[LeaseRow]) -> Result<()> {
        for l in rows {
            let q = q("INSERT INTO leases (project, job, generation, node, sets, status, started, finished) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (project, generation) DO UPDATE SET node = excluded.node, sets = excluded.sets, status = excluded.status, finished = excluded.finished", &[project, &l.job])
                .bind(l.generation as i64).bind(l.node.clone()).bind(l.sets.clone()).bind(l.status.clone()).bind(l.started).bind(l.finished);
            self.run(q).await?;
        }
        Ok(())
    }

    /// plan gap: no planned write removes `table_versions` rows; gc (`gc::collect`) needs one
    /// for the versions whose manifests it deleted, or the next run finds them again.
    pub async fn forget_versions(
        &mut self,
        project: &str,
        table: &str,
        versions: &[u64],
    ) -> Result<()> {
        let sql =
            "DELETE FROM table_versions WHERE project = $1 AND tbl = $2 AND lance_version = $3";
        for v in versions {
            self.run(q(sql, &[project, table]).bind(*v as i64)).await?;
        }
        Ok(())
    }
}

/// An uncommitted transaction rolls back (sqlx drops it) and leaves `inflight`.
impl Drop for CatalogTx<'_> {
    fn drop(&mut self) {
        self.inflight.finish(self.id);
    }
}

fn table_row(r: &AnyRow) -> Result<TableRow> {
    Ok(TableRow {
        name: get(r, 0)?,
        kind: parsed("table kind", get(r, 1)?, TableKind::parse)?,
        created: get(r, 2)?,
    })
}

fn view_row(r: &AnyRow) -> Result<ViewRow> {
    Ok(ViewRow {
        name: get(r, 0)?,
        sql: get(r, 1)?,
        params: get(r, 2)?,
        stored: get::<i64>(r, 3)? != 0,
    })
}

fn version_row(r: &AnyRow) -> Result<VersionRow> {
    fn parse<T: serde::de::DeserializeOwned>(r: &AnyRow, i: usize) -> Result<T> {
        serde_json::from_str(&get::<String>(r, i)?).map_err(Error::catalog)
    }
    Ok(VersionRow {
        table: get(r, 0)?,
        seq: u(r, 1)?,
        version: u(r, 2)?,
        jobs: parse(r, 3)?,
        kind: parsed("version kind", get(r, 4)?, VersionKind::parse)?,
        rows: u(r, 5)?,
        time: get(r, 6)?,
        columns: parse(r, 7)?,
        files: parse(r, 8)?,
        manifest_size: u(r, 9)?,
    })
}

fn recipe_row(r: &AnyRow) -> Result<RecipeRow> {
    Ok(RecipeRow {
        table_name: get(r, 0)?,
        column: get(r, 1)?,
        op_key: get(r, 2)?,
        version: get(r, 3)?,
        job: get(r, 4)?,
        defined: get(r, 5)?,
    })
}

fn job_row(r: &AnyRow) -> Result<JobRow> {
    Ok(JobRow {
        id: get(r, 0)?,
        name: get(r, 1)?,
        status: get(r, 2)?,
        submitted: get(r, 3)?,
        started: get(r, 4)?,
        finished: get(r, 5)?,
        git_commit: get(r, 6)?,
        git_dirty_hash: get(r, 7)?,
        client_host: get(r, 8)?,
        targets: get(r, 9)?,
        pinned: get::<i64>(r, 10)? != 0,
        inputs: get(r, 11)?,
        outputs: get::<Option<String>>(r, 12)?.unwrap_or_else(|| "{}".into()),
        error: get(r, 13)?,
        bundle: get(r, 14)?,
    })
}

fn call_row(r: &AnyRow) -> Result<CallRow> {
    Ok(CallRow {
        id: get(r, 0)?,
        job: get(r, 1)?,
        op: get(r, 2)?,
        call_key: get(r, 3)?,
        table: get(r, 4)?,
        status: get(r, 5)?,
        rows_out: get(r, 6)?,
        result_blob: get(r, 7)?,
        cursor: get(r, 8)?,
        started: get(r, 9)?,
        finished: get(r, 10)?,
        base: get(r, 11)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// spec `test_positions_after_a_coordinator_crash_are_never_reused`, store side: a block
    /// reserved before a reopen is never handed out again (spec 5.53).
    #[tokio::test]
    async fn reserved_blocks_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("catalog.db").display());
        let first = {
            let c = Catalog::open(&url).await.unwrap();
            c.reserve_block("p", "pos", 1 << 40).await.unwrap()
        };
        assert_eq!(first, 0..1 << 40);
        let c = Catalog::open(&url).await.unwrap();
        let next = c.reserve_block("p", "pos", 1 << 40).await.unwrap();
        assert!(next.start >= first.end);
        let other = c.reserve_block("", "generation", 1 << 20).await.unwrap();
        assert_eq!(other, 0..1 << 20);
    }

    #[test]
    fn version_kinds_round_trip() {
        for (k, s) in KINDS {
            assert_eq!(k.as_str(), s);
            assert_eq!(VersionKind::parse(s), Some(k));
        }
    }
}
