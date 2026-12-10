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
        let mem = self.mem.read().unwrap();
        let mut out = Vec::new();
        for f in mem.files.values().filter(|f| {
            f.table_id == t
                && f.id != f.fragment
                && f.column_name.is_some()
                && f.version <= v
                && f.retired.is_none_or(|r| r > v as i64)
        }) {
            let item = (f.column_name.clone().unwrap(), f.op_key, f.value_type.clone());
            if !out.contains(&item) {
                out.push(item);
            }
        }
        Ok(out)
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
        let mem = self.mem.read().unwrap();
        Ok(mem
            .files
            .values()
            .filter(|f| {
                f.table_id == t
                    && f.version <= v
                    && f.retired.is_none_or(|r| r > v as i64)
                    && frags.contains(&f.fragment)
            })
            .cloned()
            .collect())
    }

    pub async fn files(&self, t: TableId, v: u64) -> Result<Vec<File>> {
        let mem = self.mem.read().unwrap();
        Ok(mem
            .files
            .values()
            .filter(|f| f.table_id == t && f.version <= v && f.retired.is_none_or(|r| r > v as i64))
            .cloned()
            .collect())
    }

    pub async fn version_job_for_lance(&self, t: TableId, lance: u64) -> Result<Option<JobId>> {
        let mem = self.mem.read().unwrap();
        Ok(mem
            .versions
            .get(&t)
            .and_then(|vs| vs.iter().find(|v| v.lance == lance && v.job.is_some()).and_then(|v| v.job)))
    }

    pub async fn recipes(&self, t: TableId) -> Result<Vec<Recipe>> {
        let mem = self.mem.read().unwrap();
        let mut out: Vec<_> =
            mem.recipes.iter().filter(|r| r.table_id == t && r.removed.is_none()).cloned().collect();
        out.sort_by_key(|r| r.defined);
        Ok(out)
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
        let km = self.ve().keep_map().await?;
        let mut out = Vec::new();
        let mut cur = op_key;
        while let Some(&next) = km.0.get(&cur) {
            if next == op_key || out.contains(&next) {
                break;
            }
            out.push(next);
            cur = next;
        }
        Ok(out)
    }

    pub async fn coverage(&self, t: TableId) -> Result<Vec<Coverage>> {
        let mem = self.mem.read().unwrap();
        Ok(mem.coverage.iter().filter(|c| c.table_id == t).cloned().collect())
    }

    pub async fn drop_coverage(&self, t: TableId, col: &str) -> Result<()> {
        self.mem.write().unwrap().coverage.retain(|c| !(c.table_id == t && c.column_name == col));
        Ok(())
    }

    pub async fn cell_runs(&self, keys: &[Key]) -> Result<Vec<File>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let mem = self.mem.read().unwrap();
        Ok(mem
            .files
            .values()
            .filter(|f| f.retired.is_none() && f.op_key.is_some_and(|k| keys.contains(&k)))
            .cloned()
            .collect())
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
        self.ve().mark_dirty();
        Ok(next)
    }

    pub async fn set_tag(&self, tag: &str, job: JobId) -> Result<()> {
        let q = "INSERT OR REPLACE INTO tags VALUES (?1, ?2)";
        query(q).bind(tag).bind(job).execute(&self.pool).await.map_err(failed("set_tag"))?;
        self.ve().mark_dirty();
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
        let mem = self.mem.read().unwrap();
        Ok(mem
            .versions
            .get(&t)
            .and_then(|vs| vs.iter().find(|x| x.version == v))
            .map(|x| if x.lance == 0 { v } else { x.lance }))
    }

    pub async fn versions(&self, t: TableId) -> Result<Vec<Version>> {
        self.versions_after(t, 0).await
    }

    pub async fn versions_after(&self, t: TableId, after: u64) -> Result<Vec<Version>> {
        let mem = self.mem.read().unwrap();
        Ok(mem
            .versions
            .get(&t)
            .map(|vs| vs.iter().filter(|v| v.version > after).cloned().collect())
            .unwrap_or_default())
    }

    pub(crate) fn all_recipes(&self) -> Vec<Recipe> {
        self.mem.read().unwrap().recipes.clone()
    }
    pub(crate) fn all_versions(&self) -> Vec<Version> {
        self.mem.read().unwrap().versions.values().flatten().cloned().collect()
    }
    pub(crate) fn all_heads(&self) -> Vec<fg_model::record::Head> {
        self.mem.read().unwrap().heads.values().cloned().collect()
    }
    pub(crate) fn all_files(&self) -> Vec<File> {
        self.mem.read().unwrap().files.values().cloned().collect()
    }

    /// Updates `supergroup_done` bitmasks and records lightweight `runs` snapshots inside the
    /// round's single SQLite transaction (zero extra transactions).
    pub(crate) async fn record_ve_round_meta_tx(
        &self,
        tx: &mut sqlx::SqliteConnection,
        advances: &[crate::catalog::Advance],
    ) -> Result<()> {
        let mut km = fg_logic::value_edge::KeepMap::default();
        for r in query("SELECT new_fn, old_fn FROM fn_keep")
            .fetch_all(&mut *tx)
            .await
            .map_err(failed("fn_keep"))?
        {
            if let (Ok(n), Ok(o)) = (r.get::<String, _>(0).parse(), r.get::<String, _>(1).parse()) {
                km.insert(n, o);
            }
        }
        let mask = fg_logic::value_edge::all_mask();
        for a in advances {
            let src = self.source_id(a.table);
            let q_src = "SELECT seq, group_hash, del_seq FROM sources WHERE source_id=?1 ORDER BY seq ASC";
            let rows = query(q_src).bind(&src).fetch_all(&mut *tx).await.map_err(failed("ve_sources"))?;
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
            let q_stats = "INSERT INTO group_stats VALUES (?1,?2,?3,?4) \
                ON CONFLICT(group_hash,edge_hash) DO UPDATE \
                SET min_val=MIN(min_val,excluded.min_val), max_val=MAX(max_val,excluded.max_val)";
            for (fid, col, lo, hi) in &a.stats {
                let gh = sgs
                    .iter()
                    .find(|g| g.0 == fid.0)
                    .map(|g| g.1.to_string())
                    .unwrap_or_else(|| crate::tables::group_key(a.table, *fid).to_string());
                query(q_stats)
                    .bind(gh)
                    .bind(col)
                    .bind(*lo)
                    .bind(*hi)
                    .execute(&mut *tx)
                    .await
                    .map_err(failed("group_stats"))?;
            }
            if a.coverage.is_empty() && a.job.is_none() {
                continue;
            }
            if !a.coverage.is_empty() && !sgs.is_empty() {
                let job_graph = match a.job {
                    Some(jid) => query("SELECT ir FROM jobs WHERE id = ?1")
                        .bind(jid)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(failed("job_ir"))?
                        .and_then(|r| r.get::<Option<Vec<u8>>, _>(0))
                        .and_then(|b| fg_logic::ir::GraphSpec::decode(&b).ok()),
                    None => None,
                };
                let tname = self.mem.read().unwrap().tables.get(&a.table).map(|t| t.name.clone());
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
                    let edge_hash = job_graph
                        .as_ref()
                        .zip(tname.as_deref())
                        .and_then(|(g, tn)| g.edge_hashes.get(&format!("{tn}.{}", c.column_name)).copied())
                        .unwrap_or_else(|| {
                            Key::derive(fg_model::ids::Domain::Edge, &[&canon.0, &c.recipe.0])
                        });
                    let cur: Option<Vec<u8>> = query(
                        "SELECT done_bits FROM supergroup_done WHERE supergroup=?1 AND edge_hash=?2 AND mask=?3 AND del_seq=0",
                    )
                    .bind(sg.to_string())
                    .bind(edge_hash.to_string())
                    .bind(mask.to_string())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(failed("read_done"))?
                    .map(|r| r.get(0));
                    let mut bits =
                        cur.and_then(|b| b.try_into().ok().map(fg_model::edge::DoneBits)).unwrap_or_default();
                    bits.set(bit);
                    query("INSERT OR REPLACE INTO supergroup_done VALUES (?1,?2,?3,0,?4,?5)")
                        .bind(sg.to_string())
                        .bind(edge_hash.to_string())
                        .bind(mask.to_string())
                        .bind(bits.0.as_slice())
                        .bind(canon.to_string())
                        .execute(&mut *tx)
                        .await
                        .map_err(failed("write_done"))?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn record_fn_keep(&self, new_fn: Key, old_fn: Key) -> Result<()> {
        query("INSERT OR REPLACE INTO fn_keep VALUES (?1, ?2)")
            .bind(new_fn.to_string())
            .bind(old_fn.to_string())
            .execute(self.ve().pool())
            .await
            .map_err(failed("record_fn_keep"))?;
        self.ve().mark_dirty();
        Ok(())
    }
}
