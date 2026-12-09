//! Query and mutation helpers on `catalog::Catalog` (files, recipes, jobs, ops, keeps, coverage,
//! cell runs, chains, ranks, tags, table edits).

use crate::catalog::Catalog;
use crate::catalog_put::{CatalogEdit, failed};
use fg_model::fleet::{Chain, Op};
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::{Args, Coverage, File, Job, Recipe, TableKind, Version};
use fg_model::{Error, Result};
use sqlx::{Row, query, query_as};

impl Catalog {
    pub async fn cell_value_types(
        &self,
        t: TableId,
        v: u64,
    ) -> Result<Vec<(String, Option<Key>, Option<String>)>> {
        let rows = query(
            "SELECT DISTINCT column_name, op_key, value_type FROM files WHERE table_id=?1 AND id!=fragment AND column_name IS NOT NULL AND version<=?2 AND (retired IS NULL OR retired>?2)",
        )
        .bind(t)
        .bind(v as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(failed("cell_value_types"))?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get(0), r.get::<Option<String>, _>(1).and_then(|s| s.parse().ok()), r.get(2)))
            .collect())
    }

    pub async fn files_for_fragments(
        &self,
        t: TableId,
        v: u64,
        frags: &std::collections::BTreeSet<fg_model::ids::FileId>,
    ) -> Result<Vec<File>> {
        if frags.is_empty() {
            return Ok(vec![]);
        }
        let ph = vec!["?"; frags.len()].join(",");
        let sql = format!(
            "SELECT * FROM files WHERE table_id=?1 AND version<=?2 AND (retired IS NULL OR retired>?2) AND fragment IN ({ph}) ORDER BY id"
        );
        let mut q = query_as::<_, File>(sqlx::AssertSqlSafe(sql)).bind(t).bind(v as i64);
        for f in frags {
            q = q.bind(*f);
        }
        q.fetch_all(&self.pool).await.map_err(failed("files_for_fragments"))
    }

    pub async fn files(&self, t: TableId, v: u64) -> Result<Vec<File>> {
        query_as::<_, File>(
            "SELECT * FROM files WHERE table_id=?1 AND version<=?2 AND (retired IS NULL OR retired>?2) ORDER BY id",
        )
        .bind(t)
        .bind(v as i64)
        .fetch_all(&self.pool)
        .await
        .map_err(failed("files"))
    }

    pub async fn version_job_for_lance(&self, t: TableId, lance: u64) -> Result<Option<JobId>> {
        let row: Option<(Option<String>,)> = sqlx::query_as(
            "SELECT job FROM versions WHERE table_id=?1 AND lance=?2 AND job IS NOT NULL ORDER BY version ASC LIMIT 1",
        )
        .bind(t)
        .bind(lance as i64)
        .fetch_optional(&self.pool)
        .await
        .map_err(failed("version_job_for_lance"))?;
        Ok(row.and_then(|(j,)| j).and_then(|j| j.parse::<JobId>().ok()))
    }

    pub async fn recipes(&self, t: TableId) -> Result<Vec<Recipe>> {
        query_as::<_, Recipe>(
            "SELECT * FROM recipes WHERE table_id=?1 AND removed IS NULL ORDER BY defined ASC",
        )
        .bind(t)
        .fetch_all(&self.pool)
        .await
        .map_err(failed("recipes"))
    }

    pub async fn set_recipe(&self, t: TableId, col: &str, op_key: Key, args: &Args) -> Result<()> {
        let r = Recipe {
            table_id: t,
            column_name: col.into(),
            op_key,
            job: None,
            defined: crate::jobs::now(),
            args: args.clone(),
            recipe: Key::default(),
            removed: None,
        };
        self.put(&[r]).await
    }

    pub async fn job(&self, id: JobId) -> Result<Option<Job>> {
        query_as::<_, Job>("SELECT * FROM jobs WHERE id=?1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("job"))
    }

    pub async fn op(&self, op_key: Key) -> Result<Option<Op>> {
        query_as::<_, Op>("SELECT * FROM ops WHERE op_key=?1 LIMIT 1")
            .bind(op_key)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("op"))
    }

    pub async fn keeps(&self, op_key: Key) -> Result<Vec<Key>> {
        let rows = query("SELECT kept_key FROM keeps WHERE op_key=?1")
            .bind(op_key)
            .fetch_all(&self.pool)
            .await
            .map_err(failed("keeps"))?;
        rows.into_iter().map(|r| r.get::<String, _>(0).parse::<Key>()).collect()
    }

    pub async fn coverage(&self, t: TableId) -> Result<Vec<Coverage>> {
        query_as::<_, Coverage>("SELECT * FROM coverage WHERE table_id=?1")
            .bind(t)
            .fetch_all(&self.pool)
            .await
            .map_err(failed("coverage"))
    }

    pub async fn drop_coverage(&self, t: TableId, col: &str) -> Result<()> {
        query("DELETE FROM coverage WHERE table_id=?1 AND column_name=?2")
            .bind(t)
            .bind(col)
            .execute(&self.pool)
            .await
            .map_err(failed("drop_coverage"))?;
        Ok(())
    }

    pub async fn cell_runs(&self, keys: &[Key]) -> Result<Vec<File>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let ph = vec!["?"; keys.len()].join(",");
        let sql = format!("SELECT * FROM files WHERE op_key IN ({ph}) AND retired IS NULL");
        let mut q = query_as::<_, File>(sqlx::AssertSqlSafe(sql));
        for k in keys {
            q = q.bind(*k);
        }
        q.fetch_all(&self.pool).await.map_err(failed("cell_runs"))
    }

    pub async fn column_cell_runs(&self, op_key: Key) -> Result<Vec<File>> {
        self.cell_runs(&[op_key]).await
    }

    pub async fn chains(&self, keys: &[Key]) -> Result<Vec<Chain>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let ph = vec!["?"; keys.len()].join(",");
        let sql = format!("SELECT * FROM chains WHERE call_key IN ({ph})");
        let mut q = query_as::<_, Chain>(sqlx::AssertSqlSafe(sql));
        for k in keys {
            q = q.bind(*k);
        }
        q.fetch_all(&self.pool).await.map_err(failed("chains"))
    }

    pub async fn rank(&self, t: TableId, name: &str) -> Result<i64> {
        let r = query("SELECT rank FROM writers WHERE table_id=?1 AND name=?2")
            .bind(t)
            .bind(name)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("rank"))?;
        if let Some(r) = r {
            return Ok(r.get(0));
        }
        let key = format!("rank:{}:{}", t.0, name);
        let r = query("SELECT value FROM meta WHERE key=?1")
            .bind(&key)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("rank meta"))?;
        if let Some(r) = r {
            return Ok(r.get::<String, _>(0).parse().unwrap_or(1));
        }
        let next = self.reserve_many(&[(format!("ranks:{}", t.0), 1)]).await?[0].start as i64;
        query("INSERT OR REPLACE INTO meta VALUES (?1, ?2)")
            .bind(&key)
            .bind(next.to_string())
            .execute(&self.pool)
            .await
            .map_err(failed("rank save"))?;
        Ok(next)
    }

    pub async fn set_tag(&self, tag: &str, job: JobId) -> Result<()> {
        let _ = self.ve().set_tag(tag, &job.to_string()).await;
        query("INSERT OR REPLACE INTO tags VALUES (?1, ?2)")
            .bind(tag)
            .bind(job)
            .execute(&self.pool)
            .await
            .map_err(failed("set_tag"))?;
        Ok(())
    }

    pub async fn recent_job_irs(&self) -> Result<Vec<String>> {
        let rows = query("SELECT ir FROM jobs WHERE ir IS NOT NULL ORDER BY submitted DESC LIMIT 64")
            .fetch_all(&self.pool)
            .await
            .map_err(failed("recent_job_irs"))?;
        Ok(rows.into_iter().map(|r| r.get(0)).collect())
    }

    pub(crate) async fn renamed(&self, old: &str, new: &str) -> Result<(TableId, CatalogEdit)> {
        if self.table_id(new).await?.is_some() {
            return Err(Error::Conflict(format!("table {new:?} already exists")));
        }
        let t = self.table_id(old).await?.ok_or_else(|| Error::NotFound(format!("table {old:?}")))?;
        let mut row = self.table_row(t).await?;
        row.name = new.into();
        Ok((t, CatalogEdit::Table(row)))
    }

    pub(crate) async fn dropped(&self, name: &str) -> Result<(TableId, CatalogEdit)> {
        let t = self.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))?;
        let mut row = self.table_row(t).await?;
        row.dropped = Some(crate::jobs::now());
        Ok((t, CatalogEdit::Table(row)))
    }

    pub(crate) async fn viewed(&self, name: &str, definition: String) -> Result<(TableId, CatalogEdit)> {
        let t = self.table(name, TableKind::View).await?;
        let mut row = self.table_row(t).await?;
        row.definition = Some(definition);
        Ok((t, CatalogEdit::Table(row)))
    }

    pub async fn lance_version(&self, t: TableId, v: u64) -> Result<Option<u64>> {
        let r = query("SELECT lance FROM versions WHERE table_id=?1 AND version=?2")
            .bind(t)
            .bind(v as i64)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("lance_version"))?;
        Ok(r.map(|r| match r.get::<i64, _>(0) as u64 {
            0 => v,
            l => l,
        }))
    }

    pub async fn versions(&self, t: TableId) -> Result<Vec<Version>> {
        self.versions_after(t, 0).await
    }

    pub async fn versions_after(&self, t: TableId, after: u64) -> Result<Vec<Version>> {
        query_as::<_, Version>("SELECT * FROM versions WHERE table_id=?1 AND version>?2 ORDER BY version ASC")
            .bind(t)
            .bind(after as i64)
            .fetch_all(&self.pool)
            .await
            .map_err(failed("versions_after"))
    }

    /// Updates `supergroup_done` bitmasks and records lightweight `runs` snapshots inside the
    /// round's single SQLite transaction (zero extra transactions).
    pub(crate) async fn record_ve_round_meta_tx(
        &self,
        tx: &mut sqlx::SqliteConnection,
        advances: &[crate::catalog::Advance],
    ) {
        let mut km = fg_logic::value_edge::KeepMap::default();
        if let Ok(rs) = query("SELECT new_fn, old_fn FROM fn_keep").fetch_all(&mut *tx).await {
            for r in rs {
                if let (Ok(n), Ok(o)) = (r.get::<String, _>(0).parse(), r.get::<String, _>(1).parse()) {
                    km.insert(n, o);
                }
            }
        }
        let mask = fg_logic::value_edge::all_mask();
        for a in advances {
            for (fid, col, lo, hi) in &a.stats {
                let _ = query("INSERT OR REPLACE INTO group_stats VALUES (?1,?2,?3,?4,?5)")
                    .bind(a.table)
                    .bind(*fid)
                    .bind(col)
                    .bind(*lo)
                    .bind(*hi)
                    .execute(&mut *tx)
                    .await;
            }
            if a.coverage.is_empty() && a.job.is_none() {
                continue;
            }
            let src = format!("t{}", a.table.0);
            let Ok(rows) =
                query("SELECT seq, group_hash, del_seq FROM sources WHERE source_id=?1 ORDER BY seq ASC")
                    .bind(&src)
                    .fetch_all(&mut *tx)
                    .await
            else {
                continue;
            };
            let sgs: Vec<(u64, Key, u64)> = rows
                .into_iter()
                .filter_map(|r| {
                    Some((
                        r.get::<i64, _>(0) as u64,
                        r.get::<String, _>(1).parse().ok()?,
                        r.get::<i64, _>(2) as u64,
                    ))
                })
                .collect();
            if !a.coverage.is_empty() && !sgs.is_empty() {
                let gk: Vec<Key> = sgs.iter().map(|g| g.1).collect();
                for c in &a.coverage {
                    let Some(pos) = sgs.iter().position(|g| g.0 == c.fragment.0) else { continue };
                    let (slot, bit) =
                        (pos / fg_model::edge::SUPERGROUP_SIZE, pos % fg_model::edge::SUPERGROUP_SIZE);
                    let ch = &gk[slot * fg_model::edge::SUPERGROUP_SIZE
                        ..((slot + 1) * fg_model::edge::SUPERGROUP_SIZE).min(gk.len())];
                    let sg = if ch.len() == fg_model::edge::SUPERGROUP_SIZE {
                        fg_logic::value_edge::supergroup_hash(ch)
                    } else {
                        Key::derive(fg_model::ids::Domain::Supergroup, &[b"tail", &ch[0].0])
                    };
                    let canon = km.canon_fn(c.op_key);
                    let col_done =
                        Key::derive(fg_model::ids::Domain::Edge, &[&c.recipe.0, c.column_name.as_bytes()]);
                    let tbl_done =
                        Key::derive(fg_model::ids::Domain::Edge, &[&a.table.0.to_le_bytes(), &canon.0]);
                    if let Ok(old_rs) = query(
                        "SELECT DISTINCT recipe, op_key FROM recipes WHERE table_id=?1 AND column_name=?2 AND recipe != ?3",
                    )
                    .bind(a.table)
                    .bind(&c.column_name)
                    .bind(c.recipe)
                    .fetch_all(&mut *tx)
                    .await
                    {
                        for r in old_rs {
                            if let Ok(ork) = r.try_get::<Key, _>(0) {
                                let stale = Key::derive(fg_model::ids::Domain::Edge, &[&ork.0, c.column_name.as_bytes()]);
                                let _ = query("DELETE FROM supergroup_done WHERE supergroup=?1 AND canon_fn=?2")
                                    .bind(sg.to_string()).bind(stale.to_string()).execute(&mut *tx).await;
                            }
                            if let Ok(ook) = r.try_get::<Key, _>(1) {
                                let st = Key::derive(fg_model::ids::Domain::Edge, &[&a.table.0.to_le_bytes(), &km.canon_fn(ook).0]);
                                let _ = query("DELETE FROM supergroup_done WHERE supergroup=?1 AND canon_fn=?2")
                                    .bind(sg.to_string()).bind(st.to_string()).execute(&mut *tx).await;
                            }
                        }
                    }
                    for done_key in [canon, col_done, tbl_done] {
                        let cur: Option<Vec<u8>> = query(
                            "SELECT done_bits FROM supergroup_done WHERE supergroup=?1 AND canon_fn=?2 AND mask=?3 AND del_seq=0",
                        )
                        .bind(sg.to_string()).bind(done_key.to_string()).bind(mask.to_string())
                        .fetch_optional(&mut *tx).await.ok().flatten().map(|r| r.get(0));
                        let mut bits = cur
                            .and_then(|b| b.try_into().ok().map(fg_model::edge::DoneBits))
                            .unwrap_or_default();
                        bits.set(bit);
                        let _ = query("INSERT OR REPLACE INTO supergroup_done VALUES (?1,?2,?3,0,?4)")
                            .bind(sg.to_string())
                            .bind(done_key.to_string())
                            .bind(mask.to_string())
                            .bind(bits.0.as_slice())
                            .execute(&mut *tx)
                            .await;
                    }
                }
            }
            if let Some(jid) = a.job
                && let Ok(raw) =
                    serde_json::to_vec(&sgs.iter().map(|g| (g.0, g.1.to_string(), g.2)).collect::<Vec<_>>())
            {
                let _ = query("INSERT OR IGNORE INTO runs VALUES (?1, 'default', ?2, NULL, 0)")
                    .bind(jid.to_string())
                    .bind(raw)
                    .execute(&mut *tx)
                    .await;
            }
        }
    }

    pub(crate) async fn record_fn_keep(&self, new_fn: Key, old_fn: Key) {
        let _ = query("INSERT OR REPLACE INTO fn_keep VALUES (?1, ?2)")
            .bind(new_fn.to_string())
            .bind(old_fn.to_string())
            .execute(self.ve().pool())
            .await;
    }
}
