//! Re-adopts committed rounds missed by a restored catalog snapshot from tagged manifests and edit logs.

use crate::Ctx;
use crate::catalog::Catalog;
use crate::objstore::Store;
use fg_model::ids::TableId;
use fg_model::record::{Recipe, Table};
use fg_model::{Error, Result};

pub const PROJECT: TableId = TableId(0);

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum CatalogEdit {
    Table(Table),
    Recipe(Recipe),
    Op(fg_model::fleet::Op),
    RemoveRecipe { column: String, at: fg_model::record::Time },
    Job(fg_model::record::Job),
    Token(fg_model::fleet::Token),
    Secret(fg_model::fleet::Secret),
    Store(fg_model::fleet::StoreRow),
    Pack(fg_model::fleet::Pack),
    Edge(fg_model::fleet::Edge),
    RenameColumn { old: String, new: String },
}

macro_rules! apply_edits {
    ($tx:expr, $edits:expr) => {
        for (t, e) in $edits {
            use $crate::reconcile::CatalogEdit as E;
            use $crate::records::{Values, bind_values, upsert};
            let row = match e {
                E::Table(r) => Some(bind_values!(upsert::<fg_model::record::Table, _>(), r.values())),
                E::Recipe(r) => Some(bind_values!(upsert::<fg_model::record::Recipe, _>(), r.values())),
                E::Op(r) => Some(bind_values!(upsert::<fg_model::fleet::Op, _>(), r.values())),
                E::Job(r) => Some(bind_values!(upsert::<fg_model::record::Job, _>(), r.values())),
                E::Token(r) => Some(bind_values!(upsert::<fg_model::fleet::Token, _>(), r.values())),
                E::Secret(r) => Some(bind_values!(upsert::<fg_model::fleet::Secret, _>(), r.values())),
                E::Store(r) => Some(bind_values!(upsert::<fg_model::fleet::StoreRow, _>(), r.values())),
                E::Pack(r) => Some(bind_values!(upsert::<fg_model::fleet::Pack, _>(), r.values())),
                E::Edge(r) => Some(bind_values!(upsert::<fg_model::fleet::Edge, _>(), r.values())),
                _ => None,
            };
            if let Some(q) = row {
                q.execute(&mut *$tx).await.ctx("catalog")?;
            }
            if let E::RemoveRecipe { column, at } = e {
                let rm = "UPDATE recipes SET removed = $3 WHERE table_id = $1 AND column_name = $2 AND removed IS NULL";
                sqlx::query(rm).bind(*t).bind(column).bind(*at).execute(&mut *$tx).await.ctx("catalog")?;
                let cov = "DELETE FROM coverage WHERE table_id = $1 AND column_name = $2";
                sqlx::query(cov).bind(*t).bind(column).execute(&mut *$tx).await.ctx("catalog")?;
            }
            if let E::RenameColumn { old, new } = e {
                for table in ["recipes", "coverage", "files"] {
                    let sql = format!("UPDATE {table} SET column_name = $3 WHERE table_id = $1 AND column_name = $2");
                    sqlx::query(sqlx::AssertSqlSafe(sql)).bind(*t).bind(old).bind(new).execute(&mut *$tx).await.ctx("catalog")?;
                }
            }
        }
    };
}
pub(crate) use apply_edits;

impl Catalog {
    pub async fn table_row(&self, t: TableId) -> Result<Table> {
        let q = fg_model::record::Query {
            filter: Some("id = ?".into()),
            binds: vec![t.0.into()],
            ..Default::default()
        };
        self.rows::<Table>(q).await?.pop().ok_or_else(|| Error::NotFound(format!("table {}", t.0)))
    }
    pub async fn op(&self, key: fg_model::ids::Key) -> Result<Option<fg_model::fleet::Op>> {
        let sql = "SELECT * FROM ops WHERE op_key = $1";
        crate::catalog::on!(self, p => sqlx::query_as(sql).bind(key).fetch_optional(p).await).ctx("catalog")
    }
    pub async fn renamed(&self, old: &str, new: &str) -> Result<(TableId, CatalogEdit)> {
        if self.table_id(new).await?.is_some() {
            return Err(Error::Invalid(format!("table {new:?} exists")));
        }
        let t = self.table_id(old).await?.ok_or_else(|| Error::NotFound(format!("table {old:?}")))?;
        let active = self.tables().await?;
        let mut bare_ctx = None;
        for v in &active {
            let Some(d) = v.definition.as_deref() else { continue };
            let reads = if let Ok(u) = serde_json::from_str::<crate::sql::Unstored>(d) {
                u.reads
            } else if let Ok(s) = serde_json::from_str::<crate::classify::StoredView>(d) {
                let ctx = bare_ctx.get_or_insert_with(|| {
                    let cfg = lance::deps::datafusion::prelude::SessionConfig::new()
                        .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
                    lance::deps::datafusion::prelude::SessionContext::new_with_config(cfg)
                });
                crate::classify::view_reads(&s.sql, &crate::sqltext::Params::from_json(&s.params)?, ctx)?
            } else {
                continue;
            };
            if reads.iter().any(|r| r.split('@').next() == Some(old)) {
                return Err(Error::Invalid(format!("table {old:?} is read by view {:?}", v.name)));
            }
        }
        let q = fg_model::record::Query {
            filter: Some("source = ? AND dropped IS NULL".into()),
            binds: vec![old.into()],
            ..Default::default()
        };
        for w in self.rows::<fg_model::fleet::Writer>(q).await? {
            if let Some(dst) = active.iter().find(|x| x.id == w.table_id) {
                return Err(Error::Invalid(format!("table {old:?} is a source of table {:?}", dst.name)));
            }
        }
        Ok((t, CatalogEdit::Table(Table { name: new.to_owned(), ..self.table_row(t).await? })))
    }
    pub async fn viewed(&self, name: &str, definition: String) -> Result<(TableId, CatalogEdit)> {
        let t = self.table(name, fg_model::record::TableKind::View).await?;
        Ok((t, CatalogEdit::Table(Table { definition: Some(definition), ..self.table_row(t).await? })))
    }
    pub async fn dropped(&self, name: &str) -> Result<(TableId, CatalogEdit)> {
        let t = self.table_id(name).await?.ok_or_else(|| Error::NotFound(format!("table {name:?}")))?;
        for v in self.tables().await? {
            let def =
                v.definition.as_deref().and_then(|d| serde_json::from_str::<crate::sql::Unstored>(d).ok());
            if def.is_some_and(|d| d.reads.contains(name)) {
                return Err(Error::Invalid(format!("table {name:?} is read by view {:?}", v.name)));
            }
        }
        Ok((
            t,
            CatalogEdit::Table(Table { dropped: Some(crate::catalog::now()), ..self.table_row(t).await? }),
        ))
    }
}

/// Value-Edge recovery replays `_commits/<seq:012>.cbor` via `ve_commit::VeCatalog::takeover_and_replay`.
pub async fn reconcile(_store: &Store, _cat: &Catalog) -> Result<u64> {
    Ok(0)
}
