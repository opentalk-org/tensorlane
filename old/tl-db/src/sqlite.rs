mod transaction;
use crate::heads::Heads;
use crate::relation::{TABLES, table};
use crate::transaction::location_size;
use crate::{Database, DatabaseStats, LOCATION_BATCH, LOCATION_BYTES, Relation, Transaction};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, ToSql, TransactionBehavior, params, params_from_iter,
};
use std::cell::{Cell, RefCell};
use std::fs::File;
use std::path::Path;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};
use tl_core::{Error, Result, invalid};

// One store per database. The private owner lock spans every connection and WAL recovery.
pub struct Sqlite {
    connection: Mutex<Connection>,
    branches: AtomicU64,
    heads: Heads,
    stats: Mutex<DatabaseStats>,
    // Drop after the connection to retain ownership through WAL shutdown.
    _owner: Owner,
}
struct Owner(File);
impl Drop for Owner {
    fn drop(&mut self) {
        // An unrelated fork may keep the file open until exec. Release
        // the lock now, with final descriptor close as the OS backstop.
        let _ = self.0.unlock();
    }
}
struct Snapshot<'a> {
    conn: &'a Connection,
    write: bool,
    branches: &'a AtomicU64,
    heads: &'a Heads,
    invalidated: &'a RefCell<Vec<Option<String>>>,
    stats: Cell<DatabaseStats>,
}
fn sql(err: rusqlite::Error) -> Error {
    Error::Runtime(format!("catalog transaction failed ({:?}): {err}", err.sqlite_error_code()))
}

/// A panic while holding the catalog connection leaves this owner's
/// in-memory state (open transaction, caches, fences) untrustworthy.
/// Stop instead of serving errors forever. The catalog is crash-safe, the
/// owner lock is released by the kernel and the next client launches a
/// fresh owner that runs normal crash recovery.
pub(crate) fn poisoned() -> ! {
    let _ = std::io::Write::write_all(&mut std::io::stderr(), b"catalog lock poisoned, stopping owner\n");
    std::process::abort()
}

impl Sqlite {
    // Older launchers do not recognize the PostgreSQL marker. Keep them
    // from starting a second authority over the frozen SQLite snapshot.
    pub fn retire(self) -> Result<()> {
        self.connection
            .lock()
            .unwrap_or_else(|_| poisoned())
            .execute_batch("PRAGMA user_version=2")
            .map_err(sql)
    }

    pub(crate) fn export(
        &self,
        table: &str,
        mut copy: impl FnMut(&[String], &[Vec<u8>]) -> Result<()>,
    ) -> Result<()> {
        let conn = self.connection.lock().unwrap_or_else(|_| poisoned());
        let mut stmt = conn.prepare(&format!("SELECT id,body FROM {table} ORDER BY id")).map_err(sql)?;
        let mut rows = stmt.query([]).map_err(sql)?;
        let (mut keys, mut values, mut size) = (Vec::new(), Vec::new(), 0);
        while let Some(row) = rows.next().map_err(sql)? {
            let value: Vec<u8> = row.get(1).map_err(sql)?;
            size += value.len();
            keys.push(row.get(0).map_err(sql)?);
            values.push(value);
            if keys.len() >= LOCATION_BATCH || size >= LOCATION_BYTES {
                copy(&keys, &values)?;
                keys.clear();
                values.clear();
                size = 0;
            }
        }
        if !keys.is_empty() {
            copy(&keys, &values)?;
        }
        Ok(())
    }

    pub fn connect(dir: &Path, create: bool) -> Result<Self> {
        let owner = File::open(dir).map_err(|_| invalid("catalog directory unavailable"))?;
        owner.try_lock().map_err(|_| invalid("catalog already has an owner"))?;
        let owner = Owner(owner);
        if dir.join("postgres").try_exists().map_err(|_| invalid("cannot check migration fence"))? {
            return Err(invalid("catalog migrated to PostgreSQL"));
        }
        let path = dir.join("catalog.sqlite");
        if create {
            File::create_new(&path).map_err(|_| invalid("cannot create catalog over existing state"))?;
        }
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE).map_err(sql)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
        PRAGMA foreign_keys=ON; PRAGMA cache_size=-8192; PRAGMA busy_timeout=5000;",
        )
        .map_err(sql)?;
        if create {
            conn.execute_batch("BEGIN IMMEDIATE").map_err(sql)?;
            for (_, table) in TABLES {
                conn.execute_batch(&format!(
                    "CREATE TABLE {table} (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID"
                ))
                .map_err(sql)?;
            }
            conn.execute_batch("PRAGMA user_version=1; COMMIT;").map_err(sql)?;
            owner.0.sync_all().map_err(|_| invalid("catalog directory sync failed"))?;
        }
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0)).map_err(sql)?;
        if version != 1 {
            return Err(invalid("unrecognized catalog version"));
        }
        // A catalog created before a relation existed lacks its table. Every
        // relation starts empty (value reuse records only skip recomputation),
        // so creating the missing tables is the whole upgrade.
        let tables = TABLES.iter().map(|(_, table)| {
            format!(
                "CREATE TABLE IF NOT EXISTS {table} (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;"
            )
        });
        conn.execute_batch(&format!("BEGIN IMMEDIATE; {} COMMIT;", tables.collect::<String>()))
            .map_err(sql)?;
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS link_parent ON links(substr(id,66)) WHERE length(id)=129",
        )
        .map_err(sql)?;
        Ok(Self {
            branches: AtomicU64::default(),
            heads: Default::default(),
            connection: Mutex::new(conn),
            stats: Mutex::default(),
            _owner: owner,
        })
    }
}

impl Database for Sqlite {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T> {
        let mut conn = self.connection.lock().unwrap_or_else(|_| poisoned());
        let mode = if write { TransactionBehavior::Immediate } else { TransactionBehavior::Deferred };
        let tx = conn.transaction_with_behavior(mode).map_err(sql)?;
        let invalidated = RefCell::new(Vec::new());
        let snapshot = Snapshot {
            heads: &self.heads,
            invalidated: &invalidated,
            branches: &self.branches,
            conn: &tx,
            write,
            stats: Cell::new(*self.stats.lock().unwrap()),
        };
        let result = work(&snapshot);
        let mut stats = snapshot.stats.get();
        stats.transactions += 1;
        stats.writes += u64::from(write);
        *self.stats.lock().unwrap() = stats;
        let value = result?;
        tx.commit().map_err(sql)?;
        for branch in invalidated.into_inner() {
            self.heads.invalidate(branch);
        }
        Ok(value)
    }
    fn stats(&self) -> DatabaseStats {
        *self.stats.lock().unwrap()
    }
}

#[cfg(test)]
#[path = "tests/sqlite.rs"]
mod tests;
