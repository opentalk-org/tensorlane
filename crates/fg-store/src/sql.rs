//! SQL over tables and system tables (DataFusion). A query is rewritten on tokens first: `t FOR
//! VERSION AS OF v` becomes the table reference `"t@v"`, and parameters become literals. Tables
//! resolve through the overlay provider, so SQL and `get` see the same recipe visibility; `fg.*`
//! resolves through the system provider. Only queries run; `functions` adds what DataFusion lacks.

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::overlay::OverlayTable;
use crate::{Ctx, functions, system};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_model::ids::{JobId, TableId};
use fg_model::{Error, Result};
use lance::deps::datafusion;
use serde_json::Value;
use std::sync::Arc;

/// Query parameters, bound as literals.
#[derive(Clone, Debug, Default)]
pub enum Params {
    #[default]
    None,
    /// `$1`, `$2`, … or `?` in order.
    Positional(Vec<Value>),
    /// `:name` or `$name`.
    Named(serde_json::Map<String, Value>),
}

fn literal(v: &Value) -> Token {
    match v {
        Value::Null => Token::make_keyword("NULL"),
        Value::Bool(b) => Token::make_keyword(if *b { "TRUE" } else { "FALSE" }),
        Value::Number(n) => Token::Number(n.to_string(), false),
        Value::String(s) => Token::SingleQuotedString(s.clone()),
        v => Token::SingleQuotedString(v.to_string()),
    }
}

fn keyword(t: &Token, k: Keyword) -> bool {
    matches!(t, Token::Word(w) if w.keyword == k)
}

/// Rewrites version clauses and binds `params`.
pub fn rewrite(sql: &str, params: &Params) -> Result<String> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let solid =
        |from: usize| (from..tokens.len()).find(|&j| !matches!(tokens[j], Token::Whitespace(_)));
    let mut next = 0;
    let mut param = |name: &str| -> Result<Token> {
        let value = match (params, name.parse::<usize>()) {
            (Params::Positional(v), Ok(n)) => v.get(n.wrapping_sub(1)),
            (Params::Positional(v), Err(_)) if name.is_empty() => (v.get(next), next += 1).0,
            (Params::Named(m), Err(_)) => m.get(name),
            _ => None,
        };
        value
            .map(literal)
            .ok_or_else(|| Error::Invalid(format!("no value for parameter {name}")))
    };
    let (mut out, mut i): (Vec<Token>, usize) = (vec![], 0);
    while i < tokens.len() {
        let clause = [
            Keyword::FOR,
            Keyword::VERSION,
            Keyword::AS,
            Keyword::OF,
            Keyword::NoKeyword,
        ];
        let at: Vec<usize> = clause
            .iter()
            .scan(Some(i), |j, _| (*j).map(|at| (*j = solid(at + 1), at).1))
            .collect();
        let is_clause = at.len() == 5
            && clause[..4]
                .iter()
                .zip(&at)
                .all(|(k, &j)| keyword(&tokens[j], *k));
        match &tokens[i] {
            _ if is_clause => {
                let version = match &tokens[at[4]] {
                    Token::Number(n, _) => n.clone(),
                    Token::SingleQuotedString(v) => v.clone(),
                    other => return Err(Error::Invalid(format!("FOR VERSION AS OF {other}"))),
                };
                while matches!(out.last(), Some(Token::Whitespace(_))) {
                    out.pop();
                }
                let Some(Token::Word(table)) = out.pop() else {
                    return Err(Error::Invalid("FOR VERSION AS OF needs a table".into()));
                };
                let name = format!("{}@{version}", table.value);
                out.push(Token::Word(Word {
                    value: name,
                    quote_style: Some('"'),
                    keyword: Keyword::NoKeyword,
                }));
                i = at[4] + 1;
                continue;
            }
            Token::Placeholder(p) => out.push(param(p.trim_start_matches(['$', '?', ':']))?),
            Token::Colon
                if !matches!(out.last(), Some(Token::Colon))
                    && matches!(tokens.get(i + 1), Some(Token::Word(_))) =>
            {
                let Some(Token::Word(w)) = tokens.get(i + 1) else {
                    unreachable!()
                };
                out.push(param(&w.value)?);
                i += 1;
            }
            t => out.push(t.clone()),
        }
        i += 1;
    }
    let text = |t: &Token| match t {
        Token::SingleQuotedString(s) => format!("'{}'", s.replace('\'', "''")),
        t => t.to_string(),
    };
    Ok(out.iter().map(text).collect())
}

/// User tables by name, as `name` or `name@version`.
#[derive(Debug)]
struct Tables {
    store: Store,
    catalog: Catalog,
    names: Vec<String>,
}

impl Tables {
    async fn open(&self, name: &str) -> Result<Option<OverlayTable>> {
        let (name, version) = name
            .split_once('@')
            .map_or((name, None), |(n, v)| (n, Some(v)));
        let Some(t) = self.catalog.table_id(name).await? else {
            return Ok(None);
        };
        let version = match version {
            None => None,
            Some(v) => Some(self.version(t, v).await?),
        };
        OverlayTable::open(&self.store, &self.catalog, t, version)
            .await
            .map(Some)
    }

    async fn version(&self, t: TableId, v: &str) -> Result<u64> {
        let versions = self.catalog.versions(t).await?;
        let found = match (v.parse::<u64>(), v.parse::<JobId>()) {
            (Ok(n), _) => versions.iter().find(|r| r.version == n),
            (_, Ok(job)) => versions.iter().rfind(|r| r.job == Some(job)),
            _ => None,
        };
        found
            .map(|r| r.version)
            .ok_or_else(|| Error::NotFound(format!("version {v}")))
    }
}

#[async_trait]
impl SchemaProvider for Tables {
    fn table_names(&self) -> Vec<String> {
        self.names.clone()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        let table = self
            .open(name)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(table.map(|t| Arc::new(t) as Arc<dyn TableProvider>))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.names
            .iter()
            .any(|n| n == name.split('@').next().unwrap_or(name))
    }
}

/// A session over the store: user tables, `fg.*` and the extra functions.
pub async fn context(store: &Store, catalog: &Catalog) -> Result<SessionContext> {
    // Strings stay `Utf8`, as stored and as clients read them.
    let config =
        SessionConfig::new().set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false);
    let mut ctx = SessionContext::new_with_config(config);
    let names = catalog
        .tables()
        .await?
        .into_iter()
        .map(|t| t.name)
        .collect();
    let tables = Tables {
        store: store.clone(),
        catalog: catalog.clone(),
        names,
    };
    let default = ctx
        .catalog("datafusion")
        .expect("the default catalog exists");
    default
        .register_schema("public", Arc::new(tables))
        .ctx("sql")?;
    default
        .register_schema("fg", Arc::new(system::Fg::new(catalog.clone())))
        .ctx("sql")?;
    functions::register(&mut ctx)?;
    Ok(ctx)
}

/// Runs a query to completion.
pub async fn query(store: &Store, catalog: &Catalog, q: &str) -> Result<Vec<RecordBatch>> {
    query_with(store, catalog, q, &Params::None).await
}

pub async fn query_with(
    store: &Store,
    catalog: &Catalog,
    q: &str,
    params: &Params,
) -> Result<Vec<RecordBatch>> {
    let ctx = context(store, catalog).await?;
    let only_queries = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let df = ctx
        .sql_with_options(&rewrite(q, params)?, only_queries)
        .await;
    let df = df.map_err(|e| Error::Invalid(e.to_string()))?;
    df.collect().await.ctx("sql")
}

#[cfg(test)]
#[path = "tests/sql.rs"]
mod tests;
