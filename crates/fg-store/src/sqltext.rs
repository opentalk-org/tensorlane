//! The SQL text of a query before planning: `t FOR VERSION AS OF v` becomes `"t@v"` and parameters
//! literals (`rewrite`: JSON params coerce as literals, not as placeholders); only queries and their
//! `EXPLAIN` pass (`gate`); `*` over a table leaves out its system columns (`hide_system`).

use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{Cte, Expr, GroupByExpr, Ident, Query, Select, SelectItem};
use datafusion::sql::sqlparser::ast::{
    SetExpr, Statement, TableFactor, With, helpers::attached_token::AttachedToken,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use lance::deps::datafusion;
use serde_json::Value;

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

impl Params {
    /// Parameters as JSON: an array (positional), an object (named), or empty or null (none).
    pub fn from_json(json: &str) -> Result<Params> {
        let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("SQL parameters {json:?}: {e}"));
        match serde_json::from_str(if json.is_empty() { "null" } else { json }).map_err(|e| bad(&e))? {
            Value::Null => Ok(Params::None),
            Value::Array(a) => Ok(Params::Positional(a)),
            Value::Object(o) => Ok(Params::Named(o)),
            other => Err(bad(&format!("{other} is not an array or object"))),
        }
    }
}

/// The `(table, version)` pairs `sql` reads with `FOR VERSION AS OF`.
pub fn pinned(sql: &str, params: &Params) -> Result<Vec<(String, String)>> {
    let text = rewrite(sql, params)?;
    let tokens =
        Tokenizer::new(&GenericDialect {}, &text).tokenize().map_err(|e| Error::Invalid(e.to_string()))?;
    let at = |t: &Token| match t {
        Token::Word(w) if w.quote_style == Some('"') => {
            w.value.split_once('@').map(|(t, v)| (t.into(), v.into()))
        }
        _ => None,
    };
    Ok(tokens.iter().filter_map(at).collect())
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

/// `sql` with `params` bound, parsed and rendered back: a view's identity, blind to formatting.
pub fn canonical(sql: &str, params: &Params) -> Result<String> {
    let bad = |e: &dyn std::fmt::Display| Error::Invalid(format!("view {sql:?}: {e}"));
    let text = rewrite(sql, params)?;
    let parsed = Parser::parse_sql(&GenericDialect {}, &text).map_err(|e| bad(&e))?;
    match &parsed[..] {
        [one] => Ok(one.to_string()),
        _ => Err(bad(&"one statement expected")),
    }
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
                let bound = match &tokens[at[4]] {
                    Token::Placeholder(p) => param(p.trim_start_matches(['$', '?', ':']))?,
                    other => other.clone(),
                };
                let version = match bound {
                    Token::Number(n, _) => n,
                    Token::SingleQuotedString(v) => v,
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
            // `:name` binds after an operator, keyword, `(` or `,`; after a value or `[` it is
            // an array slice (`a[1:n]`, `a[:n]`).
            Token::Colon
                if matches!(tokens.get(i + 1), Some(Token::Word(_)))
                    && !matches!(
                        out.iter().rev().find(|t| !matches!(t, Token::Whitespace(_))),
                        Some(
                            Token::Colon
                                | Token::Number(..)
                                | Token::LBracket
                                | Token::RBracket
                                | Token::RParen
                        ) | Some(Token::SingleQuotedString(_))
                    )
                    && !matches!(out.iter().rev().find(|t| !matches!(t, Token::Whitespace(_))),
                        Some(Token::Word(w)) if w.keyword == Keyword::NoKeyword) =>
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
        Token::Word(w) if w.quote_style == Some('"') => format!("\"{}\"", w.value.replace('"', "\"\"")),
        t => t.to_string(),
    };
    Ok(out.iter().map(text).collect())
}

pub fn read_only(what: &dyn std::fmt::Display) -> Error {
    Error::Invalid(format!("SQL is read-only: {what}"))
}

/// The query a statement or its `EXPLAIN` runs; others are refused or left to `verify_plan`.
pub fn gate(statement: &mut DfStatement) -> Result<Option<&mut Statement>> {
    if let DfStatement::Statement(s) = statement
        && !matches!(**s, Statement::Query(_))
    {
        let text: String = s.to_string().chars().take(80).collect();
        return Err(read_only(&format!("{text} is not a query; only queries run")));
    }
    match statement {
        DfStatement::Explain(e) => gate(&mut e.statement),
        DfStatement::Statement(s) => Ok(Some(s)),
        _ => Ok(None),
    }
}

/// Leaves the system columns (`_`-prefixed but `_id`; of `fg.*` only `_pos`) of stored tables out of
/// every `*` and `t.*` (sql.md): each is planned alone over the same `FROM` and replaced by its columns.
/// Columns of a `WITH` name or subquery stay; a `*` that does not plan alone stays as written.
pub async fn hide_system(ctx: &SessionContext, s: &mut Statement) {
    if let Statement::Query(q) = s {
        query(&ctx.state(), q, &[]).await;
    }
}

fn query<'a>(state: &'a SessionState, q: &'a mut Query, outer: &'a [Cte]) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let mut ctes = outer.to_vec();
        for cte in q.with.iter_mut().flat_map(|w| &mut w.cte_tables) {
            query(state, &mut cte.query, &ctes).await;
            ctes.push(cte.clone());
        }
        let shell = Query { order_by: None, limit_clause: None, fetch: None, with: with(&ctes), ..q.clone() };
        body(state, &mut q.body, &shell).await;
    })
}

fn with(ctes: &[Cte]) -> Option<With> {
    let cte_tables = ctes.to_vec();
    (!ctes.is_empty()).then(|| With { with_token: AttachedToken::empty(), recursive: false, cte_tables })
}

fn body<'a>(state: &'a SessionState, b: &'a mut SetExpr, shell: &'a Query) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let ctes = shell.with.iter().flat_map(|w| w.cte_tables.clone()).collect::<Vec<_>>();
        match b {
            SetExpr::Select(s) => select(state, s, shell).await,
            SetExpr::Query(q) => query(state, q, &ctes).await,
            SetExpr::SetOperation { left, right, .. } => {
                body(state, left, shell).await;
                body(state, right, shell).await;
            }
            _ => {}
        }
    })
}

/// The subqueries and nested joins in `f`, and the names its subqueries are known by.
fn factors<'a>(f: &'a mut TableFactor, out: &mut Vec<&'a mut Query>, derived: &mut Vec<String>) {
    match f {
        TableFactor::Derived { subquery, alias, .. } => {
            derived.extend(alias.as_ref().map(|a| a.name.value.clone()));
            out.push(subquery);
        }
        TableFactor::NestedJoin { table_with_joins: t, .. } => {
            factors(&mut t.relation, out, derived);
            t.joins.iter_mut().for_each(|j| factors(&mut j.relation, out, derived));
        }
        _ => {}
    }
}

async fn select(state: &SessionState, s: &mut Select, shell: &Query) {
    let ctes: Vec<Cte> = shell.with.iter().flat_map(|w| w.cte_tables.clone()).collect();
    let (mut inner, mut kept) = (vec![], ctes.iter().map(|c| c.alias.name.value.clone()).collect::<Vec<_>>());
    for t in &mut s.from {
        factors(&mut t.relation, &mut inner, &mut kept);
        t.joins.iter_mut().for_each(|j| factors(&mut j.relation, &mut inner, &mut kept));
    }
    for q in inner {
        query(state, q, &ctes).await;
    }
    let mut items = vec![];
    for item in std::mem::take(&mut s.projection) {
        let star = match &item {
            SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) => {
                o.opt_replace.is_none() && o.opt_rename.is_none()
            }
            _ => false,
        };
        let expanded = match star {
            true => columns(state, s, shell, item.clone(), &kept).await,
            false => None,
        };
        match expanded {
            Some(columns) => items.extend(columns),
            None => items.push(item),
        }
    }
    s.projection = items;
}

/// The columns `item` (a `*`) gives over the `FROM` of `s`, less stored tables' system ones.
async fn columns(
    state: &SessionState,
    s: &Select,
    shell: &Query,
    item: SelectItem,
    kept: &[String],
) -> Option<Vec<SelectItem>> {
    let probe = Select {
        projection: vec![item],
        selection: None,
        group_by: GroupByExpr::Expressions(vec![], vec![]),
        having: None,
        qualify: None,
        distinct: None,
        named_window: vec![],
        sort_by: vec![],
        ..s.clone()
    };
    let probe = Query { body: Box::new(SetExpr::Select(Box::new(probe))), ..shell.clone() };
    let plan = state
        .statement_to_plan(DfStatement::Statement(Box::new(Statement::Query(Box::new(probe)))))
        .await
        .ok()?;
    let mut out = vec![];
    for (qualifier, field) in plan.schema().iter() {
        let name = field.name();
        let stored = qualifier.is_some_and(|q| !kept.iter().any(|k| q.schema().is_none() && k == q.table()));
        let fg = qualifier.is_some_and(|q| q.schema() == Some("fg"));
        let system = name.starts_with('_') && name != "_id" && (!fg || name == "_pos");
        if stored && system {
            continue;
        }
        let quoted = |p: &str| Ident::with_quote('"', p);
        let mut parts: Vec<Ident> = match qualifier {
            Some(q) => [q.catalog(), q.schema(), Some(q.table())].into_iter().flatten().map(quoted).collect(),
            None => vec![],
        };
        parts.push(quoted(name));
        let expr = match parts.len() {
            1 => Expr::Identifier(parts.pop().expect("one part")),
            _ => Expr::CompoundIdentifier(parts),
        };
        out.push(SelectItem::UnnamedExpr(expr));
    }
    Some(out)
}

/// Returns the set of relation names referenced by `sql` (e.g. `fg.tables`, `a.b.t`), or `None` if unparseable.
pub fn referenced_tables(sql: &str) -> Option<std::collections::BTreeSet<String>> {
    use datafusion::sql::sqlparser::ast::visit_relations;
    use std::ops::ControlFlow;
    let stmts = datafusion::sql::parser::DFParser::parse_sql(sql).ok()?;
    let mut out = std::collections::BTreeSet::new();
    for stmt in stmts {
        let s = match stmt {
            DfStatement::Statement(s) => s,
            DfStatement::Explain(e) => match *e.statement {
                DfStatement::Statement(s) => s,
                _ => continue,
            },
            _ => continue,
        };
        let _ = visit_relations(&*s, |rel| {
            let raw = rel
                .0
                .iter()
                .map(|i| i.as_ident().map_or_else(|| i.to_string(), |id| id.value.clone()))
                .collect::<Vec<_>>()
                .join(".");
            out.insert(raw.to_lowercase());
            out.insert(raw);
            ControlFlow::<()>::Continue(())
        });
    }
    Some(out)
}

/// Transitively expands `want` with relation names referenced by any matching `(name, sql, params)` view.
pub fn expand_views(
    want: &std::collections::BTreeSet<String>,
    views: &[(String, String, String)],
) -> std::collections::BTreeSet<String> {
    let mut set = want.clone();
    loop {
        let before = set.len();
        for (name, sql, params) in views {
            if set.contains(name) || set.contains(&name.to_lowercase()) {
                let p = Params::from_json(params).unwrap_or(Params::None);
                if let Ok(rw) = rewrite(sql, &p)
                    && let Some(deps) = referenced_tables(&rw)
                {
                    set.extend(deps);
                }
            }
        }
        if set.len() == before {
            return set;
        }
    }
}
