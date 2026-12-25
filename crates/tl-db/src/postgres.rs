//! A single database session holds the PostgreSQL owner lock. Losing the
//! connection fences this owner permanently. Never reconnect under an old term.
mod transaction;
use crate::heads::Heads;
use crate::relation::{TABLES, table};
use crate::sqlite::{Sqlite, poisoned};
use crate::{Database, DatabaseStats, HeadWatch, Relation, Transaction};
use sqlx::{
    AssertSqlSafe, Connection, PgConnection,
    postgres::{PgConnectOptions, PgSslMode},
    query, query_as, query_scalar,
};
use std::{
    cell::{Cell, RefCell},
    path::PathBuf,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tl_core::{Error, Result, invalid};
use tokio::runtime::{Builder, Runtime};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresConfig {
    socket: PathBuf,
    port: u16,
    user: String,
    database: String,
    #[serde(default)]
    pub migrate: bool,
    pub store: Option<String>,
}

impl PostgresConfig {
    pub(crate) fn target(&self) -> String {
        tl_core::digest(
            "postgres-target",
            [self.socket.as_os_str().as_encoded_bytes(), &self.port.to_be_bytes(), self.database.as_bytes()],
        )
    }
}

pub struct Postgres {
    session: Mutex<Session>,
    online: AtomicBool,
    heads: Heads,
}
struct Session {
    connection: Option<PgConnection>,
    stats: DatabaseStats,
    revision: u64,
    branches: u64,
}

struct Snapshot<'a> {
    io: &'a Driver,
    connection: RefCell<&'a mut PgConnection>,
    heads: &'a Heads,
    changed: RefCell<Vec<Option<String>>>,
    stats: Cell<DatabaseStats>,
    revision: Cell<u64>,
    branches: u64,
    write: bool,
}

// A COMMIT blocked on remote_apply can outlive the caller. Never cancel it
// on the backend, reuse its connection, or infer the outcome from a timeout.
// Drop this owner and require a new session to acquire the advisory lock.
#[derive(Default)]
struct Driver {
    failed: Cell<bool>,
}

impl Driver {
    fn wait<T>(&self, query: impl Future<Output = sqlx::Result<T>>) -> Result<T> {
        if self.failed.get() {
            return Err(Error::PlanStale);
        }
        static IO: OnceLock<std::io::Result<Runtime>> = OnceLock::new();
        let rt = IO.get_or_init(|| Builder::new_multi_thread().worker_threads(1).enable_all().build());
        let _guard = rt.as_ref().map_err(|_| invalid("cannot start catalog I/O"))?.enter();
        let query =
            tokio::time::timeout(std::time::Duration::from_secs(5), tokio::task::unconstrained(query));
        match futures::executor::block_on(query) {
            Ok(Ok(value)) => Ok(value),
            failure => {
                self.failed.set(true);
                let code = match failure {
                    Ok(Err(ref e)) => e.as_database_error().and_then(|d| d.code()),
                    _ => Some("timeout".into()),
                };
                Err(Error::Runtime(format!(
                    "PostgreSQL operation failed ({}), owner fenced",
                    code.as_deref().unwrap_or("connection")
                )))
            }
        }
    }
}

const REPLICATED: &str = "SELECT NOT pg_is_in_recovery() AND current_setting('fsync')='on'
    AND current_setting('synchronous_commit')='remote_apply' AND current_setting('synchronous_standby_names')<>''
    AND EXISTS (SELECT FROM pg_stat_replication WHERE state='streaming' AND sync_state IN ('sync','quorum'))";

impl Postgres {
    pub fn online(&self) -> bool {
        self.online.load(Ordering::Acquire)
    }

    fn access<T>(&self, work: impl FnOnce(&mut Session, &Driver) -> Result<T>) -> Result<T> {
        let mut guard = self.session.lock().unwrap_or_else(|_| poisoned());
        if !self.online() {
            return Err(invalid("PostgreSQL owner fenced, restart required"));
        }
        let io = Driver::default();
        let result = work(&mut guard, &io);
        if io.failed.get() {
            self.online.store(false, Ordering::Release);
            self.heads.invalidate(None);
            guard.connection = None;
            return result.and(Err(Error::PlanStale));
        }
        result
    }

    pub fn check_replication(&self) -> Result<()> {
        self.access(|guard, io| {
            if !io.wait(
                query_scalar::<_, bool>(REPLICATED)
                    .fetch_one(guard.connection.as_mut().ok_or(Error::PlanStale)?),
            )? {
                return Err(invalid("synchronous PostgreSQL standby unavailable"));
            }
            Ok(())
        })
    }

    pub(crate) fn initialized(&self) -> Result<bool> {
        self.access(|session, io| {
            io.wait(
                query_scalar("SELECT to_regnamespace('tensorlane') IS NOT NULL")
                    .fetch_one(session.connection.as_mut().ok_or(Error::PlanStale)?),
            )
        })
    }

    pub fn initialize(&self, sqlite: Option<&Sqlite>) -> Result<()> {
        self.access(|session, io| {
            let mut tx = io.wait(session.connection.as_mut().ok_or(Error::PlanStale)?.begin())?;
            io.wait(query("CREATE SCHEMA tensorlane").execute(&mut *tx))?;
            for (_, table) in TABLES {
                let sql = AssertSqlSafe(format!(
                    "CREATE TABLE tensorlane.{table}(id text COLLATE \"C\" PRIMARY KEY, body bytea NOT NULL)"
                ));
                io.wait(query(sql).execute(&mut *tx))?;
                if let Some(db) = sqlite {
                    db.export(table, |ids, bodies| {
                        let sql = AssertSqlSafe(format!(
                            "WITH copied AS (INSERT INTO {table} SELECT * FROM unnest($1::text[],$2::bytea[])
                        RETURNING id,body) SELECT * FROM copied ORDER BY id"
                        ));
                        let rows: Vec<(String, Vec<u8>)> =
                            io.wait(query_as(sql).bind(ids).bind(bodies).fetch_all(&mut *tx))?;
                        if rows.iter().map(|(id, b)| (id, b)).ne(ids.iter().zip(bodies)) {
                            return Err(invalid("PostgreSQL import verification failed"));
                        }
                        Ok(())
                    })?;
                }
            }
            io.wait(
                query("CREATE INDEX link_parent ON tensorlane.links(substr(id,66)) WHERE length(id)=129")
                    .execute(&mut *tx),
            )?;
            io.wait(tx.commit())
        })
    }

    pub fn connect(config: &PostgresConfig) -> Result<Self> {
        if !config.socket.is_absolute() || config.database.is_empty() || config.user.is_empty() {
            return Err(invalid("expected PostgreSQL socket directory, user and dedicated database"));
        }
        let options = PgConnectOptions::new_without_pgpass()
            .socket(&config.socket)
            .port(config.port)
            .username(&config.user)
            .database(&config.database)
            .ssl_mode(PgSslMode::Disable)
            .application_name("tensorlane");
        let io = Driver::default();
        let mut connection = io.wait(PgConnection::connect_with(&options))?;
        io.wait(
            sqlx::raw_sql("SET search_path=pg_catalog,tensorlane; SET synchronous_commit=remote_apply")
                .execute(&mut connection),
        )?;
        if !io.wait(
            query_scalar::<_, bool>("SELECT pg_try_advisory_lock(730497441)").fetch_one(&mut connection),
        )? {
            return Err(invalid("PostgreSQL catalog already has an owner"));
        }
        if !io.wait(query_scalar::<_, bool>(REPLICATED).fetch_one(&mut connection))? {
            return Err(invalid("PostgreSQL requires fsync and a synchronous streaming standby"));
        }
        Ok(Self {
            online: AtomicBool::new(true),
            session: Mutex::new(Session {
                connection: Some(connection),
                stats: DatabaseStats::default(),
                revision: 0,
                branches: 0,
            }),
            heads: Heads::default(),
        })
    }
}

impl Database for Postgres {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T> {
        self.access(|guard, io| {
            let Session { connection, stats, revision, branches } = guard;
            let mut tx = io.wait(connection.as_mut().ok_or(Error::PlanStale)?.begin())?;
            if write {
                if !io.wait(query_scalar::<_, bool>(REPLICATED).fetch_one(&mut *tx))? {
                    return Err(invalid("synchronous PostgreSQL standby unavailable"));
                }
            } else {
                io.wait(
                    query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY").execute(&mut *tx),
                )?;
            }
            let snapshot = Snapshot {
                io,
                connection: RefCell::new(&mut *tx),
                heads: &self.heads,
                changed: RefCell::default(),
                stats: Cell::new(*stats),
                revision: Cell::new(*revision),
                branches: *branches,
                write,
            };
            let value = work(&snapshot)?;
            *stats = snapshot.stats.get();
            stats.transactions += 1;
            stats.writes += u64::from(write);
            let next = snapshot.revision.get();
            let changed = snapshot.changed.into_inner();
            io.wait(tx.commit())?;
            *revision = next;
            for branch in changed {
                *branches += u64::from(branch.is_some());
                self.heads.invalidate(branch);
            }
            Ok(value)
        })
    }

    fn stats(&self) -> DatabaseStats {
        self.session.lock().unwrap().stats
    }
}
