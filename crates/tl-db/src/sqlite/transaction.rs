//! Typed catalog operations within one SQLite transaction of the exclusive owner.
use super::*;
use crate::{Exclusive, HeadWatch};

impl Transaction for Snapshot<'_> {
    fn revision(&self) -> u64 {
        // The exclusive owner holds one connection for its whole term.
        self.conn.total_changes()
    }
    fn blob_links(&self, columns: &[&str]) -> Result<Vec<String>> {
        let ids = serde_json::to_string(columns).map_err(|_| Error::PlanStale)?;
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        let mut query = self
            .conn
            .prepare_cached(
                "SELECT id FROM links WHERE length(id)=129
            AND substr(id,66) IN (SELECT value FROM json_each(?1)) LIMIT 4097",
            )
            .map_err(sql)?;
        query.query_map([ids], |row| row.get(0)).map_err(sql)?.collect::<rusqlite::Result<_>>().map_err(sql)
    }
    fn exclusive_columns(
        &self,
        columns: &tl_core::Set<tl_run::ArtifactId>,
        unused: &[&str],
        after: Option<&str>,
    ) -> Result<Exclusive> {
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        let mut query = self.conn.prepare_cached(include_str!("../exclusive.sql")).map_err(sql)?;
        let ids = serde_json::to_string(columns).map_err(|_| Error::PlanStale)?;
        let unused = serde_json::to_string(unused).map_err(|_| Error::PlanStale)?;
        let rows = query
            .query_map(params![ids, unused, after], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(sql)?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql)?;
        Exclusive::from_rows(rows)
    }
    fn certificates(&self, names: &[&str], limit: usize) -> Result<Vec<(String, String)>> {
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        let mut query = self.conn.prepare_cached(include_str!("../certificates.sql")).map_err(sql)?;
        let names = serde_json::to_string(names).map_err(|_| Error::PlanStale)?;
        query
            .query_map(params![names, limit as i64], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(sql)?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql)
    }
    fn protected(&self, port: &str, branch: Option<&str>) -> Result<bool> {
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        let mut query = self.conn.prepare_cached(include_str!("../protected.sql")).map_err(sql)?;
        query.query_row(params![port, branch], |row| row.get(0)).map_err(sql)
    }
    fn holders(&self, port: &str, policy: &str) -> Result<Vec<(String, String)>> {
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        let mut query = self.conn.prepare_cached(include_str!("../holders.sql")).map_err(sql)?;
        query
            .query_map(params![port, policy], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(sql)?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql)
    }
    fn watch_head(&self, branch: &str) -> HeadWatch {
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
        let size = location_size(rows)?;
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
    fn data_branches(&self, after: &str) -> Result<Vec<String>> {
        // Two primary-key ranges. Even a store with millions of failed
        // assignments spends no time walking those refs on a branch refresh.
        // '0' immediately follows '/' in SQLite's binary collation.
        if after >= "failed0" {
            return self.page(Relation::Branch, "", after);
        }
        let query = "SELECT id FROM branches WHERE id > ?1 AND id < 'failed/'
            UNION ALL SELECT id FROM branches WHERE id >= 'failed0' ORDER BY id LIMIT 128";
        let mut stmt = self.conn.prepare_cached(query).map_err(sql)?;
        let rows: Vec<String> = stmt
            .query_map([after], |row| row.get(0))
            .map_err(sql)?
            .collect::<rusqlite::Result<_>>()
            .map_err(sql)?;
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
