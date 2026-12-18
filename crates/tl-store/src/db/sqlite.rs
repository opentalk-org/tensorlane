use super::{Database, DatabaseStats, Relation, Transaction};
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
pub(crate) struct Sqlite {
    connection: Mutex<Connection>,
    branches: AtomicU64,
    heads: super::heads::Heads,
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
    heads: &'a super::heads::Heads,
    invalidated: &'a RefCell<Vec<Option<String>>>,
    stats: Cell<DatabaseStats>,
}
fn sql(err: rusqlite::Error) -> Error {
    Error::Runtime(format!("catalog transaction failed ({:?})", err.sqlite_error_code()))
}

impl Sqlite {
    pub fn connect(dir: &Path, create: bool) -> Result<Self> {
        let owner = File::open(dir).map_err(|_| invalid("catalog directory unavailable"))?;
        owner.try_lock().map_err(|_| invalid("catalog already has an owner"))?;
        let owner = Owner(owner);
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
            conn.execute_batch(
                "BEGIN IMMEDIATE;
      CREATE TABLE authority (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE branches (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE pages (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE locations (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE uploads (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE tables (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE commits (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE completions (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE groupings (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE runs (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE pins (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE links (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE unavailable (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE packs (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE retired (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE evicted (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE leases (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      CREATE TABLE revisions (id TEXT PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID;
      PRAGMA user_version=1; COMMIT;",
            )
            .map_err(sql)?;
            owner.0.sync_all().map_err(|_| invalid("catalog directory sync failed"))?;
        }
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0)).map_err(sql)?;
        if version != 1 {
            return Err(invalid("unrecognized catalog version"));
        }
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
        let mut conn = self.connection.lock().map_err(|_| invalid("catalog lock poisoned"))?;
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
fn table(r: Relation) -> &'static str {
    match r {
        Relation::Revision => "revisions",
        Relation::Lease => "leases",
        Relation::Evicted => "evicted",
        Relation::Retired => "retired",
        Relation::Pack => "packs",
        Relation::Lost => "unavailable",
        Relation::Link => "links",
        Relation::Pin => "pins",
        Relation::Run => "runs",
        Relation::Group => "groupings",
        Relation::Proof => "completions",
        Relation::Commit => "commits",
        Relation::Table => "tables",
        Relation::Upload => "uploads",
        Relation::Location => "locations",
        Relation::Page => "pages",
        Relation::Authority => "authority",
        Relation::Branch => "branches",
    }
}
impl Transaction for Snapshot<'_> {
    fn watch_head(&self, branch: &str) -> super::HeadWatch {
        self.heads.register(branch)
    }
    fn branch_version(&self) -> u64 {
        // Only observed under the connection lock. A rolled back change
        // can invalidate a cursor but can never expose uncommitted data.
        self.branches.load(Ordering::Relaxed)
    }
    fn attach(&self, parent: &str, children: &[&str]) -> Result<()> {
        if !self.write || children.len() > 4096 {
            return Err(Error::PlanStale);
        }
        if children.is_empty() {
            return Ok(());
        }
        let ids = serde_json::to_string(children).map_err(|_| invalid("invalid reference list"))?;
        let statement = "INSERT OR REPLACE INTO links(id,body)
           SELECT j.value || ':' || ?1, X'' FROM json_each(?2) j
           WHERE NOT EXISTS (SELECT 1 FROM unavailable WHERE id=j.value)";
        let count =
            self.conn.prepare_cached(statement).map_err(sql)?.execute(params![parent, ids]).map_err(sql)?;
        if count != children.len() {
            return Err(Error::VersionGone("missing referenced generation".into()));
        }
        let mut stats = self.stats.get();
        stats.queries += 1;
        stats.bytes_written += (ids.len() + children.len() * parent.len()) as u64;
        self.stats.set(stats);
        Ok(())
    }
    fn resolve_locations(
        &self,
        ids: &[&str],
        lost: Option<&mut [bool]>,
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if ids.len() > 4096 || ids.iter().any(|key| key.len() != 64) {
            return Err(invalid("invalid location request"));
        }
        if lost.is_none() && ids.len() <= 1 {
            if let Some(key) = ids.first()
                && let Some(data) = self.lookup(Relation::Location, key)?
            {
                visit(0, &data)?;
            }
            return Ok(());
        }
        let keys = serde_json::to_string(ids).map_err(|_| invalid("invalid location list"))?;
        // Drive indexed seeks from the input even on a catalog larger than RAM.
        let mut lost = lost;
        let query = if let Some(flags) = &lost {
            if flags.len() != ids.len() {
                return Err(invalid("invalid missing location mask"));
            }
            "SELECT j.key, l.body FROM json_each(?1) j LEFT JOIN locations l ON l.id=j.value
             WHERE l.id IS NOT NULL OR EXISTS (SELECT 1 FROM unavailable u WHERE u.id=j.value)"
        } else {
            "SELECT j.key, l.body FROM json_each(?1) j CROSS JOIN locations l ON l.id=j.value"
        };
        let mut stmt = self.conn.prepare_cached(query).map_err(sql)?;
        let mut rows = stmt.query([keys]).map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        while let Some(row) = rows.next().map_err(sql)? {
            let index = row.get::<_, u32>(0).map_err(sql)? as usize;
            let body = row.get_ref(1).map_err(sql)?;
            if body == rusqlite::types::ValueRef::Null
                && let Some(flags) = lost.as_deref_mut()
            {
                flags[index] = true;
                continue;
            }
            let bytes = body.as_blob().map_err(|_| invalid("invalid location"))?;
            stats.bytes_read += bytes.len() as u64;
            self.stats.set(stats);
            visit(index, bytes)?;
        }
        Ok(())
    }
    fn insert_locations(&self, rows: &[(&str, Vec<u8>)]) -> Result<()> {
        if !self.write {
            return Err(Error::PermissionDenied("read-only snapshot".into()));
        }
        if rows.is_empty()
            || rows.len() > super::LOCATION_BATCH
            || rows.iter().any(|(id, body)| id.len() != 64 || body.len() > 1024 * 1024)
        {
            return Err(invalid("invalid location batch"));
        }
        let size = rows.iter().map(|(_, body)| body.len()).sum::<usize>();
        if rows.len() > 1 && size > super::LOCATION_BYTES {
            return Err(invalid("location batch exceeds size limit"));
        }
        // Roll back the entire attachment on conflict. SQLite's default ABORT
        // would also spool a statement journal for each multi-row insert.
        let values = ",(?,?)".repeat(rows.len() - 1);
        let query = format!("INSERT OR ROLLBACK INTO locations(id,body) VALUES (?,?){values}");
        let mut stmt = self.conn.prepare_cached(&query).map_err(sql)?;
        let args = rows.iter().flat_map(|(id, body)| [id as &dyn ToSql, body]);
        let count = stmt.execute(params_from_iter(args)).map_err(sql)?;
        if count != rows.len() {
            return Err(Error::PlanStale);
        }
        let mut stats = self.stats.get();
        stats.queries += 1;
        stats.bytes_written += size as u64;
        self.stats.set(stats);
        Ok(())
    }
    fn lookup(&self, r: Relation, key: &str) -> Result<Option<Vec<u8>>> {
        let query = format!("SELECT body FROM {} WHERE id=?1", table(r));
        let bytes: Option<Vec<u8>> = self
            .conn
            .prepare_cached(&query)
            .map_err(sql)?
            .query_row([key], |row| row.get(0))
            .optional()
            .map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        stats.pages_read += u64::from(r == Relation::Page);
        stats.bytes_read += bytes.as_ref().map_or(0, |v| v.len() as u64);
        self.stats.set(stats);
        Ok(bytes)
    }
    fn save(&self, r: Relation, key: &str, value: &[u8]) -> Result<bool> {
        if !self.write {
            return Err(Error::PermissionDenied("read-only snapshot".into()));
        }
        if value.len() > 1024 * 1024 || key.len() > 4096 {
            return Err(invalid("catalog record exceeds size limit"));
        }
        let conflict = if r == Relation::Page { "NOTHING" } else { "UPDATE SET body=excluded.body" };
        let query =
            format!("INSERT INTO {} (id,body) VALUES (?1,?2) ON CONFLICT(id) DO {conflict}", table(r));
        let changed =
            self.conn.prepare_cached(&query).map_err(sql)?.execute(params![key, value]).map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        if r == Relation::Branch && changed > 0 {
            self.branches.fetch_add(1, Ordering::Relaxed);
            self.invalidated.borrow_mut().push(Some(key.to_owned()));
        } else if r == Relation::Authority && key == "owner" && changed > 0 {
            self.invalidated.borrow_mut().push(None);
        }
        stats.pages_written += u64::from(r == Relation::Page && changed > 0);
        stats.bytes_written += (changed * value.len()) as u64;
        self.stats.set(stats);
        Ok(changed != 0)
    }
    fn page(&self, r: Relation, prefix: &str, after: &str) -> Result<Vec<String>> {
        // A prefix followed by even the largest scalar is still a valid key.
        // Seek once, then stop at the first key outside the contiguous prefix.
        let (op, start) = if after < prefix { (">=", prefix) } else { (">", after) };
        let query = format!("SELECT id FROM {} WHERE id{op}?1 ORDER BY id LIMIT 128", table(r));
        let mut stmt = self.conn.prepare_cached(&query).map_err(sql)?;
        let mut keys = stmt.query([start]).map_err(sql)?;
        let mut rows = Vec::new();
        while let Some(row) = keys.next().map_err(sql)? {
            let key: String = row.get(0).map_err(sql)?;
            if !key.starts_with(prefix) {
                break;
            }
            rows.push(key);
        }
        let mut stats = self.stats.get();
        stats.queries += 1;
        stats.bytes_read += rows.iter().map(|k| k.len() as u64).sum::<u64>();
        self.stats.set(stats);
        Ok(rows)
    }
    fn erase(&self, r: Relation, key: &str) -> Result<bool> {
        if !self.write || matches!(r, Relation::Page | Relation::Branch) {
            return Err(Error::PlanStale);
        }
        let count = self
            .conn
            .prepare_cached(&format!("DELETE FROM {} WHERE id=?1", table(r)))
            .map_err(sql)?
            .execute([key])
            .map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        Ok(count != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_directory_handle_does_not_extend_ownership() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let first = Sqlite::connect(dir.path(), true)?;
        // A child between fork and exec holds the same open file description.
        let inherited = first._owner.0.try_clone().unwrap();
        assert!(Sqlite::connect(dir.path(), false).is_err(), "two live owners");
        drop(first);
        let next = Sqlite::connect(dir.path(), false).expect("inherited handle extended ownership");
        drop(inherited);
        assert!(Sqlite::connect(dir.path(), false).is_err(), "lost the new owner's lock");
        drop(next);
        Sqlite::connect(dir.path(), false)?;
        Ok(())
    }

    #[test]
    fn prefix_pages_include_the_largest_scalar_and_its_extensions() -> Result<()> {
        let high = char::MAX;
        for prefix in ["", "key:", "a\u{10ffff}", "\u{10ffff}"] {
            let dir = tempfile::tempdir().unwrap();
            let db = Sqlite::connect(dir.path(), true)?;
            let mut keys = (0..127).map(|i| format!("{prefix}{i:03}")).collect::<Vec<_>>();
            if !prefix.is_empty() {
                keys[0] = prefix.into();
            }
            keys.extend([format!("{prefix}{high}"), format!("{prefix}{high}a")]);
            db.transaction(true, |tx| {
                for key in &keys {
                    tx.save(Relation::Pin, key, b"")?;
                }
                if !prefix.is_empty() {
                    tx.save(Relation::Pin, "0", b"")?;
                    tx.save(Relation::Pin, "z", b"")?;
                }
                Ok(())
            })?;
            db.transaction(false, |tx| {
                let first = tx.page(Relation::Pin, prefix, "")?;
                assert_eq!(first.len(), 128, "prefix {prefix:?}");
                assert_eq!(first, keys[..128]);
                assert_eq!(tx.page(Relation::Pin, prefix, &first[127])?, keys[128..]);
                assert!(tx.page(Relation::Pin, prefix, &keys[128])?.is_empty());
                Ok(())
            })?;
        }
        Ok(())
    }
}
