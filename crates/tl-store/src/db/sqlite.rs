use super::{Database, DatabaseStats, Relation, Transaction};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};
use std::cell::Cell;
use std::fs::File;
use std::path::Path;
use std::sync::Mutex;
use tl_core::{Error, Result, invalid};

// One store per database. The private owner lock spans every connection and WAL recovery.
pub(crate) struct Sqlite {
    connection: Mutex<Connection>,
    stats: Mutex<DatabaseStats>,
    _owner: File,
}
struct Snapshot<'a> {
    conn: &'a Connection,
    write: bool,
    stats: Cell<DatabaseStats>,
}
fn sql(err: rusqlite::Error) -> Error {
    Error::Runtime(format!("catalog transaction failed ({:?})", err.sqlite_error_code()))
}

impl Sqlite {
    pub fn connect(dir: &Path, create: bool) -> Result<Self> {
        let owner = File::open(dir).map_err(|_| invalid("catalog directory unavailable"))?;
        owner.try_lock().map_err(|_| invalid("catalog already has an owner"))?;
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
            owner.sync_all().map_err(|_| invalid("catalog directory sync failed"))?;
        }
        let version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0)).map_err(sql)?;
        if version != 1 {
            return Err(invalid("unrecognized catalog version"));
        }
        Ok(Self { connection: Mutex::new(conn), stats: Mutex::default(), _owner: owner })
    }
}

impl Database for Sqlite {
    fn transaction<T>(&self, write: bool, work: impl FnOnce(&dyn Transaction) -> Result<T>) -> Result<T> {
        let mut conn = self.connection.lock().map_err(|_| invalid("catalog lock poisoned"))?;
        let mode = if write { TransactionBehavior::Immediate } else { TransactionBehavior::Deferred };
        let tx = conn.transaction_with_behavior(mode).map_err(sql)?;
        let snapshot = Snapshot { conn: &tx, write, stats: Cell::new(*self.stats.lock().unwrap()) };
        let result = work(&snapshot);
        let mut stats = snapshot.stats.get();
        stats.transactions += 1;
        stats.writes += u64::from(write);
        *self.stats.lock().unwrap() = stats;
        let value = result?;
        tx.commit().map_err(sql)?;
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
    fn save(&self, r: Relation, key: &str, value: &[u8]) -> Result<()> {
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
        stats.pages_written += u64::from(r == Relation::Page && changed > 0);
        stats.bytes_written += (changed * value.len()) as u64;
        self.stats.set(stats);
        Ok(())
    }
    fn page(&self, r: Relation, prefix: &str, after: &str) -> Result<Vec<String>> {
        let query =
            format!("SELECT id FROM {} WHERE id>?1 AND id>=?2 AND id<?3 ORDER BY id LIMIT 128", table(r));
        let end = format!("{prefix}{}", char::MAX);
        let mut stmt = self.conn.prepare_cached(&query).map_err(sql)?;
        let rows = stmt
            .query_map(params![after, prefix, end], |row| row.get::<_, String>(0))
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        stats.bytes_read += rows.iter().map(|k| k.len() as u64).sum::<u64>();
        self.stats.set(stats);
        Ok(rows)
    }
    fn remove(&self, r: Relation, key: &str) -> Result<()> {
        if !self.write || r == Relation::Page {
            return Err(Error::PlanStale);
        }
        self.conn
            .prepare_cached(&format!("DELETE FROM {} WHERE id=?1", table(r)))
            .map_err(sql)?
            .execute([key])
            .map_err(sql)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        Ok(())
    }
}
