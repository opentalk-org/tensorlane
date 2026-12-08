//! Query and mutation helpers on `catalog::Catalog` (files, recipes, jobs, ops, keeps, coverage,
//! cell runs, chains, ranks, tags, table edits).

use crate::catalog::Catalog;
use crate::catalog_put::{CatalogEdit, failed};
use fg_model::fleet::{Chain, Op};
use fg_model::ids::{JobId, Key, TableId};
use fg_model::record::{Args, Coverage, File, Job, Recipe, TableKind};
use fg_model::{Error, Result};
use sqlx::{Row, query, query_as};

impl Catalog {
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
}

#[derive(Clone)]
struct FragCache {
    head: u64,
    runs: Vec<crate::tables::Run>,
    schema: Option<arrow_schema::Schema>,
    last_json: Option<String>,
}

static FRAG_CACHE: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<(String, TableId), FragCache>>,
> = std::sync::OnceLock::new();

impl Catalog {
    pub(crate) async fn fragment_runs_and_schema(
        &self,
        store: &fg_store::objstore::Store,
        t: TableId,
        h: u64,
    ) -> Result<(Vec<crate::tables::Run>, Option<arrow_schema::Schema>)> {
        let key = (store.url().as_str().to_owned(), t);
        let cached = FRAG_CACHE.get_or_init(Default::default).lock().unwrap().get(&key).cloned();
        if let Some(mut c) = cached {
            if c.head == h {
                return Ok((c.runs, c.schema));
            }
            if h > c.head {
                let any_ret: Option<(i64,)> = sqlx::query_as(
                    "SELECT 1 FROM files WHERE table_id = ?1 AND retired IS NOT NULL AND retired > ?2 AND retired <= ?3 LIMIT 1",
                )
                .bind(t.0 as i64)
                .bind(c.head as i64)
                .bind(h as i64)
                .fetch_optional(&self.pool)
                .await
                .map_err(failed("frag_delta_ret"))?;
                if any_ret.is_none() {
                    let rows = sqlx::query(
                        "SELECT id, tail_start, tail_end, value_type, extra FROM files WHERE table_id = ?1 AND id = fragment AND version > ?2 AND version <= ?3 AND (retired IS NULL OR retired > ?3) ORDER BY id",
                    )
                    .bind(t.0 as i64)
                    .bind(c.head as i64)
                    .bind(h as i64)
                    .fetch_all(&self.pool)
                    .await
                    .map_err(failed("frag_delta"))?;
                    let mut ok = true;
                    for r in rows {
                        let extra: String = r.get(4);
                        if extra.contains("ext_parquet") {
                            ok = false;
                            break;
                        }
                        let fid = fg_model::ids::FileId(r.get::<i64, _>(0) as u64);
                        let (ts, te) = (r.get::<i64, _>(1) as u64, r.get::<i64, _>(2) as u64);
                        c.runs.push(crate::tables::Run {
                            path: crate::tables::group_obj_path(t, fid),
                            tail: ts..te,
                        });
                        let vt: Option<String> = r.get(3);
                        if vt.as_deref() != c.last_json.as_deref() {
                            if let Some(ref json) = vt
                                && let Ok(sc) = serde_json::from_str::<arrow_schema::Schema>(json)
                            {
                                c.schema = Some(match c.schema {
                                    Some(prev) => merge_two_schemas(prev, sc),
                                    None => sc,
                                });
                                c.last_json = vt;
                            } else {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        c.head = h;
                        let out = (c.runs.clone(), c.schema.clone());
                        FRAG_CACHE.get_or_init(Default::default).lock().unwrap().insert(key, c);
                        return Ok(out);
                    }
                }
            }
        }
        let files = self.files(t, h).await?;
        let mut runs = Vec::new();
        let mut schemas = Vec::new();
        let mut seen_json = std::collections::HashSet::new();
        let mut last_json = None;
        for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
            runs.push(crate::tables::Run {
                path: crate::tables::group_obj_path(t, f.id),
                tail: f.tail_start..f.tail_end,
            });
            if let Some(meta) = fg_store::ext_parquet::parse_ext(f) {
                schemas.push(fg_store::ext_parquet::table_schema(&meta)?.as_ref().clone());
            } else if let Some(json) = f.value_type.as_deref() {
                last_json = Some(json.to_owned());
                if seen_json.insert(json)
                    && let Ok(sc) = serde_json::from_str::<arrow_schema::Schema>(json)
                {
                    schemas.push(sc);
                }
            }
        }
        if schemas.is_empty()
            && let Some(f) = files.iter().rev().find(|f| f.id == f.fragment && f.retired.is_none())
            && let Ok(b) = crate::tables::read_fragment(store, t, f.id).await
        {
            schemas.push(b.schema().as_ref().clone());
        }
        let schema = schemas.into_iter().reduce(merge_two_schemas);
        let entry = FragCache { head: h, runs: runs.clone(), schema: schema.clone(), last_json };
        let mut g = FRAG_CACHE.get_or_init(Default::default).lock().unwrap();
        if g.len() > 256 {
            g.clear();
        }
        g.insert(key, entry);
        Ok((runs, schema))
    }
}

fn merge_two_schemas(merged: arrow_schema::Schema, s: arrow_schema::Schema) -> arrow_schema::Schema {
    let mut fs: Vec<arrow_schema::Field> = merged.fields().iter().map(|f| (**f).clone()).collect();
    for f in s.fields() {
        if let Some(g) = fs.iter_mut().find(|g| g.name() == f.name()) {
            if let Ok(dt) = fg_store::schema::widen(f.name(), g.data_type(), f.data_type()) {
                *g = g.clone().with_data_type(dt);
            }
        } else {
            fs.push((**f).clone());
        }
    }
    arrow_schema::Schema::new(fs)
}
