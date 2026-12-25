//! A read-only look at a SQLite catalog that another process may own.
//!
//! Listing many projects must neither take ownership of their stores nor
//! write to them. [`crate::Sqlite::connect`] locks the catalog
//! directory and upgrades the schema, so a peek opens its own connection:
//! - with both WAL side files present (an owner is live, or exited without a
//!   final checkpoint): `mode=ro&readonly_shm=1`, which reads the WAL and
//!   never creates or writes either file;
//! - with neither present (the last owner checkpointed and removed them):
//!   `immutable=1`, which reads the main file without creating side files.
//!   An owner that starts meanwhile is detected afterwards and the read
//!   repeats in the first mode.
//!
//! A plain read-only open would create `-wal` and `-shm` in the second case.
use crate::relation::table;
use crate::{Relation, decode};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::de::DeserializeOwned;
use std::path::Path;
use std::time::Duration;
use tl_core::{Error, Result, invalid};

/// One consistent read snapshot of a catalog.
pub struct Peek<'a>(&'a Connection);

impl Peek<'_> {
    pub fn get<T: DeserializeOwned>(&self, relation: Relation, key: &str) -> Result<Option<T>> {
        self.raw(relation, key)?.as_deref().map(decode).transpose()
    }

    pub fn raw(&self, relation: Relation, key: &str) -> Result<Option<Vec<u8>>> {
        let statement = format!("SELECT body FROM {} WHERE id=?1", table(relation));
        let body: Option<Vec<u8>> = self
            .0
            .query_row(&statement, params![key], |row| row.get(0))
            .optional()
            .map_err(|e| Error::Runtime(format!("catalog peek failed: {e}")))?;
        Ok(body)
    }

    /// Rows of `relation`, excluding keys in `[skip.0, skip.1)` when given.
    pub fn count(&self, relation: Relation, skip: Option<(&str, &str)>) -> Result<u64> {
        let (low, high) = skip.unwrap_or(("", ""));
        let statement = format!("SELECT count(*) FROM {} WHERE NOT (id >= ?1 AND id < ?2)", table(relation));
        let rows: i64 = self
            .0
            .query_row(&statement, params![low, high], |row| row.get(0))
            .map_err(|e| Error::Runtime(format!("catalog peek failed: {e}")))?;
        Ok(rows.max(0) as u64)
    }

    /// Up to `limit` (key, body) rows of `relation` after `after`, in key order.
    pub fn rows(&self, relation: Relation, after: &str, limit: usize) -> Result<Vec<(String, Vec<u8>)>> {
        let statement =
            format!("SELECT id, body FROM {} WHERE id > ?1 ORDER BY id LIMIT ?2", table(relation));
        let failed = |e: rusqlite::Error| Error::Runtime(format!("catalog peek failed: {e}"));
        let mut statement = self.0.prepare(&statement).map_err(failed)?;
        let rows = statement
            .query_map(params![after, limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(failed)?;
        rows.collect::<rusqlite::Result<_>>().map_err(failed)
    }
}

fn side(path: &Path, suffix: &str) -> Result<bool> {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    Path::new(&name).try_exists().map_err(|_| invalid("cannot inspect the catalog"))
}

/// Percent-encode a path for an SQLite `file:` URI.
fn uri(path: &Path, query: &str) -> Result<String> {
    let text = path.to_str().ok_or_else(|| invalid("catalog path is not UTF-8"))?;
    let mut out = String::from("file:");
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' | b'/' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    Ok(format!("{out}?{query}"))
}

/// Read one snapshot of the catalog in `dir` (the store's `catalog`
/// directory). `None` when there is no SQLite catalog to read.
pub fn peek<T>(dir: &Path, work: impl Fn(&Peek) -> Result<T>) -> Result<Option<T>> {
    if dir.join("postgres").try_exists().map_err(|_| invalid("cannot check migration fence"))? {
        return Err(invalid("catalog migrated to PostgreSQL"));
    }
    let path = dir.join("catalog.sqlite");
    if !path.try_exists().map_err(|_| invalid("cannot inspect the catalog"))? {
        return Ok(None);
    }
    for _ in 0..2 {
        let query = match (side(&path, "-wal")?, side(&path, "-shm")?) {
            (true, true) => "mode=ro&readonly_shm=1",
            (false, false) => "immutable=1",
            // Recovery or shutdown is between the two files: report, never create.
            _ => return Err(Error::Runtime("catalog is changing owners".into())),
        };
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let failed = |e: rusqlite::Error| Error::Runtime(format!("catalog peek failed: {e}"));
        let mut conn = Connection::open_with_flags(uri(&path, query)?, flags).map_err(failed)?;
        conn.busy_timeout(Duration::from_millis(250)).map_err(failed)?;
        let tx = conn.transaction().map_err(failed)?;
        let value = work(&Peek(&tx))?;
        drop(tx);
        drop(conn);
        // An owner that appeared during an immutable read may have
        // checkpointed under it: read again through the WAL.
        if query == "immutable=1" && side(&path, "-wal")? {
            continue;
        }
        return Ok(Some(value));
    }
    Err(Error::Runtime("catalog changed owners during the read".into()))
}

/// The PostgreSQL counterpart of [`peek`]: one read snapshot. It holds the
/// catalog's owner lock while it reads, so it fails beside a live owner.
pub fn peek_postgres<T>(
    config: &crate::PostgresConfig,
    work: impl Fn(&dyn crate::Transaction) -> Result<T>,
) -> Result<T> {
    crate::Database::transaction(&crate::Postgres::connect(config)?, false, work)
}
