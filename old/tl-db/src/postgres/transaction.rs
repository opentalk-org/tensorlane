//! Typed catalog operations within a single locked PostgreSQL snapshot.
use super::*;
use crate::Exclusive;

impl<'a> Snapshot<'a> {
    fn db(&self) -> std::cell::RefMut<'_, &'a mut PgConnection> {
        let mut stats = self.stats.get();
        stats.queries += 1;
        self.stats.set(stats);
        self.connection.borrow_mut()
    }

    fn mutate(&self) -> Result<()> {
        if !self.write {
            return Err(Error::PermissionDenied("read-only snapshot".into()));
        }
        self.revision.set(self.revision.get() + 1);
        Ok(())
    }
}

impl Transaction for Snapshot<'_> {
    fn revision(&self) -> u64 {
        self.revision.get()
    }
    fn branch_version(&self) -> u64 {
        self.branches
    }
    fn watch_head(&self, branch: &str) -> HeadWatch {
        self.heads.register(branch)
    }

    fn attach(&self, parent: &str, children: &[&str]) -> Result<()> {
        self.mutate()?;
        if children.len() > 4096 {
            return Err(Error::PlanStale);
        }
        let ok: bool = self.io.wait(
            query_scalar(
                "WITH child AS (SELECT unnest($1::text[]) AS id),
            saved AS (INSERT INTO links SELECT id || ':' || $2, ''::bytea FROM child
                ON CONFLICT DO NOTHING)
            SELECT NOT EXISTS (SELECT FROM child JOIN unavailable USING(id))",
            )
            .bind(children)
            .bind(parent)
            .fetch_one(&mut **self.db()),
        )?;
        if !ok {
            return Err(Error::VersionGone("missing referenced generation".into()));
        }
        Ok(())
    }
    fn blob_links(&self, columns: &[&str]) -> Result<Vec<String>> {
        self.io.wait(
            query_scalar(
                "SELECT id FROM links WHERE length(id)=129
            AND substr(id,66)=ANY($1::text[]) LIMIT 4097",
            )
            .bind(columns)
            .fetch_all(&mut **self.db()),
        )
    }
    fn exclusive_columns(
        &self,
        columns: &tl_core::Set<tl_run::ArtifactId>,
        unused: &[&str],
        after: Option<&str>,
    ) -> Result<Exclusive> {
        let ids = columns.iter().map(|id| id.0.as_str()).collect::<Vec<_>>();
        let rows = self.io.wait(
            query_as(include_str!("../pg_exclusive.sql"))
                .bind(ids)
                .bind(unused)
                .bind(after)
                .fetch_all(&mut **self.db()),
        )?;
        Exclusive::from_rows(rows)
    }
    fn certificates(&self, names: &[&str], limit: usize) -> Result<Vec<(String, String)>> {
        self.io.wait(
            query_as(include_str!("../pg_certificates.sql"))
                .bind(names)
                .bind(limit as i64)
                .fetch_all(&mut **self.db()),
        )
    }
    fn protected(&self, port: &str, branch: Option<&str>) -> Result<bool> {
        self.io.wait(
            query_scalar(include_str!("../pg_protected.sql"))
                .bind(port)
                .bind(branch)
                .fetch_one(&mut **self.db()),
        )
    }
    fn holders(&self, port: &str, policy: &str) -> Result<Vec<(String, String)>> {
        self.io.wait(
            query_as(include_str!("../pg_holders.sql")).bind(port).bind(policy).fetch_all(&mut **self.db()),
        )
    }
    fn resolve_locations(
        &self,
        ids: &[&str],
        mut lost: Option<&mut [bool]>,
        visit: &mut dyn FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        if ids.len() > 4096
            || ids.iter().any(|key| key.len() != 64)
            || lost.as_ref().is_some_and(|mask| mask.len() != ids.len())
        {
            return Err(invalid("invalid location request"));
        }
        for (page, chunk) in ids.chunks(64).enumerate() {
            let rows: Vec<(i64,Option<Vec<u8>>)> = self.io.wait(query_as("SELECT n, l.body FROM unnest($1::text[]) WITH ORDINALITY AS j(id,n)
                LEFT JOIN locations l USING(id) WHERE l.id IS NOT NULL OR ($2 AND EXISTS (SELECT FROM unavailable u WHERE u.id=j.id)) ORDER BY n")
                .bind(chunk).bind(lost.is_some()).fetch_all(&mut **self.db()))?;
            for (index, data) in rows {
                let i = page * 64 + index as usize - 1;
                if let Some(data) = data {
                    visit(i, &data)?;
                } else if let Some(mask) = lost.as_deref_mut() {
                    mask[i] = true;
                }
            }
        }
        Ok(())
    }
    fn insert_locations(&self, rows: &[(&str, Vec<u8>)]) -> Result<()> {
        self.mutate()?;
        crate::transaction::location_size(rows)?;
        let (ids, bodies): (Vec<_>, Vec<_>) = rows.iter().map(|(key, body)| (*key, body.as_slice())).unzip();
        self.io.wait(
            query("INSERT INTO locations SELECT * FROM unnest($1::text[], $2::bytea[])")
                .bind(ids)
                .bind(bodies)
                .execute(&mut **self.db()),
        )?;
        Ok(())
    }
    fn lookup(&self, r: Relation, key: &str) -> Result<Option<Vec<u8>>> {
        let sql = AssertSqlSafe(format!("SELECT body FROM {} WHERE id=$1", table(r)));
        let result: Option<Vec<u8>> =
            self.io.wait(query_scalar(sql).bind(key).fetch_optional(&mut **self.db()))?;
        let mut stats = self.stats.get();
        stats.pages_read += u64::from(r == Relation::Page);
        stats.bytes_read += result.as_ref().map_or(0, |v| v.len() as u64);
        self.stats.set(stats);
        Ok(result)
    }
    fn save(&self, r: Relation, key: &str, value: &[u8]) -> Result<bool> {
        self.mutate()?;
        if value.len() > 1024 * 1024 || key.len() > 4096 {
            return Err(invalid("catalog record exceeds size limit"));
        }
        let conflict = if r == Relation::Page { "NOTHING" } else { "UPDATE SET body=excluded.body" };
        let sql =
            AssertSqlSafe(format!("INSERT INTO {} VALUES ($1,$2) ON CONFLICT(id) DO {conflict}", table(r)));
        let changed =
            self.io.wait(query(sql).bind(key).bind(value).execute(&mut **self.db()))?.rows_affected() != 0;
        if r == Relation::Branch {
            self.changed.borrow_mut().push(Some(key.to_owned()));
        }
        if r == Relation::Authority && key == "owner" {
            self.changed.borrow_mut().push(None);
        }
        let mut stats = self.stats.get();
        stats.pages_written += u64::from(r == Relation::Page && changed);
        stats.bytes_written += u64::from(changed) * value.len() as u64;
        self.stats.set(stats);
        Ok(changed)
    }
    fn page(&self, r: Relation, prefix: &str, after: &str) -> Result<Vec<String>> {
        let (op, start) = if after < prefix { (">=", prefix) } else { (">", after) };
        let sql = AssertSqlSafe(format!("SELECT id FROM {} WHERE id{op}$1 ORDER BY id LIMIT 128", table(r)));
        let rows: Vec<String> = self.io.wait(query_scalar(sql).bind(start).fetch_all(&mut **self.db()))?;
        Ok(rows.into_iter().take_while(|k| k.starts_with(prefix)).collect())
    }
    fn data_branches(&self, after: &str) -> Result<Vec<String>> {
        if after >= "failed0" {
            return self.page(Relation::Branch, "", after);
        }
        self.io.wait(
            query_scalar(
                "SELECT id FROM branches WHERE id > $1 AND id < 'failed/'
            UNION ALL SELECT id FROM branches WHERE id >= 'failed0' ORDER BY id LIMIT 128",
            )
            .bind(after)
            .fetch_all(&mut **self.db()),
        )
    }
    fn erase(&self, r: Relation, key: &str) -> Result<bool> {
        self.mutate()?;
        if matches!(r, Relation::Page | Relation::Branch) {
            return Err(Error::PlanStale);
        }
        let sql = AssertSqlSafe(format!("DELETE FROM {} WHERE id=$1", table(r)));
        Ok(self.io.wait(query(sql).bind(key).execute(&mut **self.db()))?.rows_affected() != 0)
    }
}
