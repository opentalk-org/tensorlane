//! Disposable, bounded sort of unique inventory facts. The catalog remains
//! authoritative and every accepted withdrawal is fenced against its revision.
use rusqlite::{Connection, OptionalExtension, params};
use tl_core::{Result, runtime};
use tl_run::GcCandidate;

pub struct Inventory(Connection);

impl Inventory {
    pub fn new() -> Result<Self> {
        // Empty filename gives a private, automatically removed temp database.
        let db = Connection::open("").map_err(runtime)?;
        db.execute_batch(
            "PRAGMA cache_size=-4096; PRAGMA temp_store=FILE;
            CREATE TABLE packs(key TEXT PRIMARY KEY) WITHOUT ROWID;
            CREATE TABLE facts(id TEXT, port TEXT, seen INT, bytes INT,
                cost REAL, days REAL, shared TEXT, users INT,
                PRIMARY KEY(id, port)) WITHOUT ROWID;
            CREATE TABLE tables(id TEXT PRIMARY KEY, unused INT) WITHOUT ROWID;
            CREATE TABLE named(name TEXT, certificate TEXT,
                PRIMARY KEY(name, certificate)) WITHOUT ROWID; BEGIN;",
        )
        .map_err(runtime)?;
        Ok(Self(db))
    }

    pub fn claim(&self, key: &str) -> Result<bool> {
        self.0
            .prepare_cached("INSERT INTO packs VALUES(?) ON CONFLICT DO NOTHING")
            .map_err(runtime)?
            .execute([key])
            .map(|rows| rows == 1)
            .map_err(runtime)
    }

    /// `certificate` names an execution or a table as its own or its base.
    pub fn name(&self, name: &str, certificate: &str) -> Result<()> {
        self.0
            .prepare_cached("INSERT INTO named VALUES(?,?) ON CONFLICT DO NOTHING")
            .map_err(runtime)?
            .execute([name, certificate])
            .map(|_| ())
            .map_err(runtime)
    }

    /// Up to `limit` pairs of one of `names` and a certificate that names it.
    pub fn certificates(&self, names: &[&str], limit: usize) -> Result<Vec<(String, String)>> {
        let mut stmt = self
            .0
            .prepare_cached("SELECT name, certificate FROM named WHERE name=? LIMIT ?")
            .map_err(runtime)?;
        let mut found = Vec::new();
        for name in names {
            let left = limit.saturating_sub(found.len()) as i64;
            let rows =
                stmt.query_map(params![name, left], |r| Ok((r.get(0)?, r.get(1)?))).map_err(runtime)?;
            for row in rows {
                found.push(row.map_err(runtime)?);
            }
        }
        Ok(found)
    }

    /// Whether a table that many versions share is unused, once decided. The
    /// catalog revision of this inventory fixes the answer.
    pub fn unused(&self, table: &str) -> Result<Option<bool>> {
        self.0
            .prepare_cached("SELECT unused FROM tables WHERE id=?")
            .map_err(runtime)?
            .query_row([table], |r| r.get(0))
            .optional()
            .map_err(runtime)
    }

    pub fn decide(&self, table: &str, unused: bool) -> Result<()> {
        self.0
            .prepare_cached("INSERT INTO tables VALUES(?,?)")
            .map_err(runtime)?
            .execute(params![table, unused])
            .map(|_| ())
            .map_err(runtime)
    }

    /// Full cache hits repeat the same execution in many commits. Price
    /// and age can change, but a fenced generation needs only one trace.
    pub fn bytes(&self, id: &str, port: &str) -> Result<Option<u64>> {
        self.0
            .prepare_cached("SELECT bytes FROM facts WHERE id=? AND port=?")
            .map_err(runtime)?
            .query_row([id, port], |r| r.get::<_, i64>(0).map(|size| size as u64))
            .optional()
            .map_err(runtime)
    }

    /// `shared` names the table that this output has in common with others and
    /// how many outputs still use it. They can only be freed together.
    pub fn record(&self, item: GcCandidate, shared: Option<(String, u64)>) -> Result<()> {
        let (shared, users) = shared.unzip();
        self.0
            .prepare_cached(
                "INSERT INTO facts VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(id,port) DO UPDATE SET seen=max(seen,excluded.seen),
            cost=coalesce(max(cost,excluded.cost),cost,excluded.cost),
            days=coalesce(max(days,excluded.days),days,excluded.days)",
            )
            .map_err(runtime)?
            .execute(params![
                item.execution,
                item.port,
                i64::try_from(item.last_seen).map_err(runtime)?,
                i64::try_from(item.bytes).map_err(runtime)?,
                item.rebuild_usd,
                item.break_even_days,
                shared,
                users.map(|n| n as i64)
            ])
            .map_err(runtime)?;
        Ok(())
    }

    pub fn visit(self, mut consume: impl FnMut(GcCandidate) -> Result<()>) -> Result<()> {
        let mut stmt = self
            .0
            // Outputs with one table leave together or not at all: all of them
            // are candidates, they take the age and price of the last one, and
            // each carries its part of the bytes.
            .prepare(
                "SELECT id, port, seen, bytes/n + (rank <= bytes%n), cost, days, n - rank + 1 FROM (
                    SELECT id, port, bytes, shared, users, max(seen) OVER same AS seen,
                        max(cost) OVER same AS cost,
                        CASE WHEN count(days) OVER same = count(*) OVER same
                            THEN max(days) OVER same END AS days,
                        count(*) OVER same AS n,
                        row_number() OVER (PARTITION BY coalesce(shared, id || ':' || port)
                            ORDER BY id, port) AS rank
                    FROM facts WHERE bytes>0
                    WINDOW same AS (PARTITION BY coalesce(shared, id || ':' || port))
                ) WHERE shared IS NULL OR n=users
                ORDER BY days NULLS LAST, shared, id, port",
            )
            .map_err(runtime)?;
        let rows = stmt
            .query_map([], |r| {
                Ok(GcCandidate {
                    execution: r.get(0)?,
                    port: r.get(1)?,
                    last_seen: r.get::<_, i64>(2)? as u64,
                    bytes: r.get::<_, i64>(3)? as u64,
                    rebuild_usd: r.get(4)?,
                    break_even_days: r.get(5)?,
                    together: r.get(6)?,
                })
            })
            .map_err(runtime)?;
        for row in rows {
            consume(row.map_err(runtime)?)?;
        }
        Ok(())
    }
}
