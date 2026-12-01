//! The SQL text of a query before planning: `t FOR VERSION AS OF v` becomes the table reference
//! `"t@v"` and parameters become literals (`rewrite`, on tokens); only queries and `EXPLAIN` of
//! them pass (`gate`); `*` over a table leaves out its system columns (`hide_system`).

use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::sqlparser::ast::{ExcludeSelectItem, Ident, ObjectName, Query, Select, SelectItem};
use datafusion::sql::sqlparser::ast::{SelectItemQualifiedWildcardKind, SetExpr, Statement, TableFactor};
use datafusion::sql::sqlparser::ast::{VisitMut, VisitorMut, WildcardAdditionalOptions, visit_relations};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_model::{Error, Result};
use lance::deps::datafusion;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};
use std::ops::ControlFlow;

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

pub(crate) fn read_only(what: &dyn std::fmt::Display) -> Error {
    Error::Invalid(format!("SQL is read-only: {what}"))
}

/// The query a statement or its `EXPLAIN` runs; other statements are refused, or planned for
/// `verify_plan` to refuse writes.
pub(crate) fn gate(statement: &mut DfStatement) -> Result<Option<&mut Statement>> {
    match statement {
        DfStatement::Explain(e) => gate(&mut e.statement),
        DfStatement::Statement(s) if matches!(**s, Statement::Query(_)) => Ok(Some(s)),
        DfStatement::Statement(_) => Err(read_only(&"only queries run")),
        _ => Ok(None),
    }
}

/// Leaves the system columns of the tables `s` reads out of its `*`s.
pub(crate) async fn hide_system(ctx: &SessionContext, s: &mut Statement) {
    let hidden = hidden(ctx, s).await;
    let _ = s.visit(&mut Hide { ctes: vec![], hidden });
}

/// The columns `*` leaves out of each user table `s` names: every system column (`_`-prefixed:
/// `_pos`, `_job`, `__fg_*`, unnamed ops' `_<hash>`) but `_id` (sql.md). `fg.*` hides `_pos`.
async fn hidden(ctx: &SessionContext, s: &Statement) -> HashMap<String, Vec<String>> {
    let mut names = BTreeSet::new();
    let _ = visit_relations(s, |r| {
        if let [n] = &r.0[..] {
            names.extend(n.as_ident().map(|i| i.value.clone()));
        }
        ControlFlow::<()>::Continue(())
    });
    let opened = names.into_iter().map(|n| async move {
        let t = ctx.table_provider(n.as_str()).await.ok()?;
        let names = t.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        Some((n, names.into_iter().filter(|c| c.starts_with('_') && c != "_id").collect()))
    });
    futures::future::join_all(opened).await.into_iter().flatten().collect()
}
const HIDDEN_SYSTEM: &[&str] = &["_pos"];

/// Rewrites `*` and `t.*` over stored tables to leave out their hidden columns. Names a `WITH`
/// defines are not stored tables.
struct Hide {
    ctes: Vec<String>,
    hidden: HashMap<String, Vec<String>>,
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
    fn relation(&self, r: &TableFactor) -> Option<(String, Vec<String>)> {
        let TableFactor::Table { name, alias, .. } = r else {
            let alias = match r {
                TableFactor::Derived { alias, .. } => alias.as_ref(),
                _ => None,
            };
            return Some((alias?.name.to_string(), vec![]));
        };
        let hidden = match &name.0[..] {
            [n] if self.ctes.contains(&n.to_string()) => vec![],
            [n] => n.as_ident().and_then(|i| self.hidden.get(&i.value)).cloned().unwrap_or_default(),
            [s, _] if s.to_string() == "fg" => HIDDEN_SYSTEM.iter().map(|h| h.to_string()).collect(),
            _ => vec![],
        };
        Some((alias.as_ref().map_or_else(|| name.to_string(), |a| a.name.to_string()), hidden))
    }

    fn select(&self, s: &mut Select) {
        let from = s
            .from
            .iter()
            .flat_map(|t| std::iter::once(&t.relation).chain(t.joins.iter().map(|j| &j.relation)));
        let relations: Option<Vec<(String, Vec<String>)>> = from.map(|r| self.relation(r)).collect();
        let Some(relations) = relations.filter(|r| r.iter().any(|r| !r.1.is_empty())) else { return };
        let mut items = vec![];
        for item in s.projection.drain(..) {
            match item {
                SelectItem::Wildcard(o) if relations.len() == 1 => {
                    items.push(SelectItem::Wildcard(hide(o, &relations[0].1)))
                }
                SelectItem::Wildcard(o) => items.extend(relations.iter().map(|(q, hidden)| {
                    let o = hide(o.clone(), hidden);
                    let name = ObjectName::from(vec![Ident::new(q)]);
                    SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(name), o)
                })),
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), o) => {
                    let hidden =
                        relations.iter().find(|r| r.0 == n.to_string()).map_or(&[][..], |r| &r.1[..]);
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
fn hide(mut o: WildcardAdditionalOptions, hidden: &[String]) -> WildcardAdditionalOptions {
    let mut names = match o.opt_exclude.take() {
        None => vec![],
        Some(ExcludeSelectItem::Single(n)) => vec![n],
        Some(ExcludeSelectItem::Multiple(v)) => v,
    };
    let hidden = hidden.iter().map(|h| ObjectName::from(vec![Ident::new(h)]));
    let hidden: Vec<ObjectName> = hidden.filter(|h| !names.contains(h)).collect();
    names.extend(hidden);
    o.opt_exclude = (!names.is_empty()).then_some(ExcludeSelectItem::Multiple(names));
    o
}
