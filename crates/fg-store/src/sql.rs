//! SQL over tables and system tables (DataFusion). A query is rewritten on tokens first: `t FOR
//! VERSION AS OF v` becomes the table reference `"t@v"`, and parameters become literals. Tables
//! resolve through the overlay provider, so SQL and `get` see the same recipe visibility; `fg.*`
//! resolves through the system provider. Only queries run; `functions` adds what DataFusion lacks.
//! Results stream batch by batch (`stream`); `query` collects them for callers that want all.

use crate::catalog::Catalog;
use crate::objstore::Store;
use crate::overlay::OverlayTable;
use crate::serve::Session;
use crate::{Ctx, functions, system};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::prelude::{DataFrame, SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{ExcludeSelectItem, Ident, ObjectName, Query, Select, SelectItem};
use datafusion::sql::sqlparser::ast::{SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor};
use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut, WildcardAdditionalOptions};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_model::ids::{JobId, TableId};
use fg_model::record::TableKind;
use fg_model::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::deps::datafusion;
use serde_json::Value;
use std::ops::ControlFlow;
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
    let tokens =
        Tokenizer::new(&GenericDialect {}, sql).tokenize().map_err(|e| Error::Invalid(e.to_string()))?;
    let solid = |from: usize| (from..tokens.len()).find(|&j| !matches!(tokens[j], Token::Whitespace(_)));
    let mut next = 0;
    let mut param = |name: &str| -> Result<Token> {
        let value = match (params, name.parse::<usize>()) {
            (Params::Positional(v), Ok(n)) => v.get(n.wrapping_sub(1)),
            (Params::Positional(v), Err(_)) if name.is_empty() => (v.get(next), next += 1).0,
            (Params::Named(m), Err(_)) => m.get(name),
            _ => None,
        };
        value.map(literal).ok_or_else(|| Error::Invalid(format!("no value for parameter {name}")))
    };
    let (mut out, mut i): (Vec<Token>, usize) = (vec![], 0);
    while i < tokens.len() {
        let clause = [Keyword::FOR, Keyword::VERSION, Keyword::AS, Keyword::OF, Keyword::NoKeyword];
        let at: Vec<usize> =
            clause.iter().scan(Some(i), |j, _| (*j).map(|at| (*j = solid(at + 1), at).1)).collect();
        let is_clause = at.len() == 5 && clause[..4].iter().zip(&at).all(|(k, &j)| keyword(&tokens[j], *k));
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
                let Some(Token::Word(w)) = tokens.get(i + 1) else { unreachable!() };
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
        let (name, version) = name.split_once('@').map_or((name, None), |(n, v)| (n, Some(v)));
        let Some(t) = self.catalog.table_id(name).await? else {
            return Ok(None);
        };
        let version = match version {
            None => None,
            Some(v) => Some(self.version(t, v).await?),
        };
        OverlayTable::open(&self.store, &self.catalog, t, version).await.map(Some)
    }

    async fn version(&self, t: TableId, v: &str) -> Result<u64> {
        let versions = self.catalog.versions(t).await?;
        let found = match (v.parse::<u64>(), v.parse::<JobId>()) {
            (Ok(n), _) => versions.iter().find(|r| r.version == n),
            (_, Ok(job)) => versions.iter().rfind(|r| r.job == Some(job)),
            _ => None,
        };
        found.map(|r| r.version).ok_or_else(|| Error::NotFound(format!("version {v}")))
    }
}

#[async_trait]
impl SchemaProvider for Tables {
    fn table_names(&self) -> Vec<String> {
        self.names.clone()
    }

    async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
        if !self.table_exist(name) {
            return Ok(None);
        }
        let table = self.open(name).await.map_err(|e| DataFusionError::External(Box::new(e)))?;
        Ok(table.map(|t| Arc::new(t) as Arc<dyn TableProvider>))
    }

    fn table_exist(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name.split('@').next().unwrap_or(name))
    }
}

/// A session over the store: user tables, `fg.*` and the extra functions.
pub async fn context(store: &Store, catalog: &Catalog) -> Result<SessionContext> {
    context_as(store, catalog, &Session::default()).await
}

/// `context` for `session`: `fg.projects` and `fg.nodes` show only what it may see.
pub(crate) async fn context_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
) -> Result<SessionContext> {
    // Strings stay `Utf8`, as stored and as clients read them.
    let config = SessionConfig::new()
        .set_bool("datafusion.sql_parser.map_string_types_to_utf8view", false)
        .with_information_schema(true);
    let mut ctx = SessionContext::new_with_config(config);
    let tables = catalog.tables().await?.into_iter();
    let names = tables.filter(|t| t.kind != TableKind::System).map(|t| t.name).collect();
    let tables = Tables { store: store.clone(), catalog: catalog.clone(), names };
    let default = ctx.catalog("datafusion").expect("the default catalog exists");
    default.register_schema("public", Arc::new(tables)).ctx("sql")?;
    default
        .register_schema("fg", Arc::new(system::Fg::new(store.clone(), catalog.clone(), session.clone())))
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
    stream(store, catalog, q, params).await?.try_collect().await
}

/// Runs a query, yielding each batch as DataFusion produces it: nothing collects the result.
pub async fn stream(
    store: &Store,
    catalog: &Catalog,
    q: &str,
    params: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    stream_as(store, catalog, &Session::default(), q, params).await
}

/// `stream` in `session` (`context_as`).
pub(crate) async fn stream_as(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
    q: &str,
    params: &Params,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let batches = plan(store, catalog, session, q, params).await?.execute_stream().await.ctx("sql")?;
    // A result with no rows still sends one empty batch, so the reader learns its schema.
    let empty = Some(RecordBatch::new_empty(batches.schema()));
    let batches = batches.map(|b| b.ctx("sql").map(Some)).chain(futures::stream::iter([Ok(None)]));
    let once = batches.scan(empty, |empty, b| {
        let out = match b {
            Ok(None) => empty.take().map(Ok),
            Ok(Some(b)) => {
                *empty = None;
                Some(Ok(b))
            }
            Err(e) => Some(Err(e)),
        };
        futures::future::ready(Some(out))
    });
    Ok(once.filter_map(futures::future::ready).boxed())
}

/// The planned query; only queries plan.
pub(crate) async fn plan(
    store: &Store,
    catalog: &Catalog,
    session: &Session,
    q: &str,
    params: &Params,
) -> Result<DataFrame> {
    let ctx = context_as(store, catalog, session).await?;
    let only_queries =
        SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
    let invalid = |e: DataFusionError| Error::Invalid(e.to_string());
    let state = ctx.state();
    let dialect = state.config().options().sql_parser.dialect;
    let mut statement = state.sql_to_statement(&rewrite(q, params)?, &dialect).map_err(invalid)?;
    gate(&mut statement)?;
    let plan = state.statement_to_plan(statement).await.map_err(invalid)?;
    only_queries.verify_plan(&plan).map_err(|e| read_only(&e))?;
    ctx.execute_logical_plan(plan).await.map_err(invalid)
}

fn read_only(what: &dyn std::fmt::Display) -> Error {
    Error::Invalid(format!("SQL is read-only: {what}"))
}

/// Lets queries, `EXPLAIN` of them, `SHOW` and `DESCRIBE` through, with `*` over stored tables
/// hiding their system columns. Other statements are planned and `verify_plan` refuses writes.
fn gate(statement: &mut DfStatement) -> Result<()> {
    match statement {
        DfStatement::Explain(e) => gate(&mut e.statement),
        DfStatement::Statement(s) => match **s {
            Statement::Query(_) => {
                let _ = s.visit(&mut Hide::default());
                Ok(())
            }
            Statement::ShowTables { .. } | Statement::ShowColumns { .. } | Statement::ExplainTable { .. } => {
                Ok(())
            }
            _ => Err(read_only(&"only queries run")),
        },
        _ => Ok(()),
    }
}

/// The system columns `*` leaves out of a data table and of a system table (sql.md); they are read
/// by name.
const HIDDEN: &[&str] = &["_pos", "_job"];
const HIDDEN_SYSTEM: &[&str] = &["_pos"];

/// Rewrites `*` and `t.*` over stored tables to leave out their hidden columns. Names a `WITH`
/// defines are not stored tables.
#[derive(Default)]
struct Hide {
    ctes: Vec<String>,
}

impl VisitorMut for Hide {
    type Break = ();

    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        let ctes = q.with.iter().flat_map(|w| &w.cte_tables).map(|c| c.alias.name.value.clone());
        self.ctes.extend(ctes);
        self.body(&mut q.body);
        ControlFlow::Continue(())
    }
}

impl Hide {
    fn body(&self, body: &mut SetExpr) {
        match body {
            SetExpr::Select(s) => self.select(s),
            SetExpr::SetOperation { left, right, .. } => {
                self.body(left);
                self.body(right);
            }
            _ => {}
        }
    }

    /// The name `*` qualifies a relation by, and the columns it hides.
    fn relation(&self, r: &TableFactor) -> Option<(String, &'static [&'static str])> {
        let TableFactor::Table { name, alias, .. } = r else {
            let alias = match r {
                TableFactor::Derived { alias, .. } => alias.as_ref(),
                _ => None,
            };
            return Some((alias?.name.to_string(), &[]));
        };
        let hidden = match &name.0[..] {
            [n] if self.ctes.contains(&n.to_string()) => &[][..],
            [_] => HIDDEN,
            [s, _] if s.to_string() == "fg" => HIDDEN_SYSTEM,
            _ => &[],
        };
        Some((alias.as_ref().map_or_else(|| name.to_string(), |a| a.name.to_string()), hidden))
    }

    fn select(&self, s: &mut Select) {
        let from = s
            .from
            .iter()
            .flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)));
        let relations: Option<Vec<(String, &[&str])>> = from.map(|r| self.relation(r)).collect();
        let Some(relations) = relations.filter(|r| r.iter().any(|r| !r.1.is_empty())) else { return };
        let mut items = vec![];
        for item in s.projection.drain(..) {
            match item {
                SelectItem::Wildcard(o) if relations.len() == 1 => {
                    items.push(SelectItem::Wildcard(hide(o, relations[0].1)))
                }
                SelectItem::Wildcard(o) => items.extend(relations.iter().map(|(q, hidden)| {
                    let o = hide(o.clone(), hidden);
                    let name = ObjectName::from(vec![Ident::new(q)]);
                    SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), o)
                })),
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                    let hidden = relations.iter().find(|r| r.0 == n.to_string()).map_or(&[][..], |r| r.1);
                    let o = hide(o, hidden);
                    items.push(SelectItem::QualifiedWildcard(
                        SelectItemQualifiedWildcardKind::ObjectName(n),
                        o,
                    ))
                }
                item => items.push(item),
            }
        }
        s.projection = items;
    }
}

/// `o` excluding `hidden` too.
fn hide(mut o: WildcardAdditionalOptions, hidden: &[&str]) -> WildcardAdditionalOptions {
    let mut names = match o.opt_exclude.take() {
        None => vec![],
        Some(ExcludeSelectItem::Single(n)) => vec![n],
        Some(ExcludeSelectItem::Multiple(v)) => v,
    };
    let hidden = hidden.iter().map(|h| ObjectName::from(vec![Ident::new(*h)]));
    let hidden: Vec<ObjectName> = hidden.filter(|h| !names.contains(h)).collect();
    names.extend(hidden);
    o.opt_exclude = (!names.is_empty()).then_some(ExcludeSelectItem::Multiple(names));
    o
}

#[cfg(test)]
#[path = "tests/sql.rs"]
mod tests;
