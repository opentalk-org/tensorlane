//! Rewrites of a parsed query (spec 5.47): parameters bound as AST literals, version
//! references, the view key, the tables and identifiers a query names. Every function but
//! `prepare` takes the AST of `engine::parse`; nothing is spliced into text and re-parsed.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{
    self, Expr, ObjectName, ObjectNamePart, Query, Value, Visit, VisitMut, Visitor, VisitorMut,
    visit_relations,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_core::{Error, Result};
use fg_protocol::{Params, VersionRef};

/// plan gap: the sqlparser statement inside DataFusion's `Statement` (through `EXPLAIN`);
/// shared by classify.rs and refs.rs.
pub(crate) fn inner(stmt: &Statement) -> Option<&ast::Statement> {
    match stmt {
        Statement::Statement(s) => Some(s),
        Statement::Explain(e) => inner(&e.statement),
        _ => None,
    }
}

fn inner_mut(stmt: &mut Statement) -> Option<&mut ast::Statement> {
    match stmt {
        Statement::Statement(s) => Some(s),
        Statement::Explain(e) => inner_mut(&mut e.statement),
        _ => None,
    }
}

fn tokens(sql: &str) -> Result<Vec<Token>> {
    Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .map_err(Error::sql)
}

fn quote(s: &str, q: char) -> String {
    format!("{q}{}{q}", s.replace(q, &format!("{q}{q}")))
}

/// A token as SQL text, quotes inside quoted strings and identifiers escaped.
fn token_sql(t: &Token) -> String {
    match t {
        Token::SingleQuotedString(s) => quote(s, '\''),
        Token::Word(w) if w.quote_style == Some('"') => quote(&w.value, '"'),
        t => t.to_string(),
    }
}

fn is_kw(t: Option<&Token>, kw: Keyword) -> bool {
    matches!(t, Some(Token::Word(Word { keyword, .. })) if *keyword == kw)
}

/// The index of the next token after `i` that is not whitespace.
fn next(toks: &[Token], i: usize) -> usize {
    (i + 1..toks.len())
        .find(|j| !matches!(toks[*j], Token::Whitespace(_)))
        .unwrap_or(toks.len())
}

/// `FOR VERSION AS OF` at `i`: the index of the reference after it.
fn version_of(toks: &[Token], i: usize) -> Option<usize> {
    let a = is_kw(toks.get(i), Keyword::FOR).then(|| next(toks, i))?;
    let (b, c) = (next(toks, a), next(toks, next(toks, a)));
    let version =
        matches!(toks.get(a), Some(Token::Word(w)) if w.value.eq_ignore_ascii_case("version"));
    (version && is_kw(toks.get(b), Keyword::AS) && is_kw(toks.get(c), Keyword::OF))
        .then(|| next(toks, c))
}

/// plan gap: sqlparser 0.62 parses no `FOR VERSION AS OF` (only `FOR SYSTEM_TIME AS OF`,
/// and that only for dialects with table versioning), and splits `iceberg.db.events` into
/// three name parts. So `engine::parse` runs this token pass first (today's
/// `rewrite_versions`, `S/sql/rewrite.rs:140`): `<t> FOR VERSION AS OF <ref>` becomes the
/// one quoted name `"<t>@@<ref>"` (`versioned_name`), an external name after FROM/JOIN one
/// quoted name, and `x[1].f` becomes `x[1]['f']`. Nothing else changes; the AST steps
/// (`rewrite_versions`, `bind_params`) then work on those names.
pub fn prepare(sql: &str) -> Result<String> {
    let toks = quote_external(tokens(sql)?);
    let mut out: Vec<String> = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        if let Some(d) = version_of(&toks, i) {
            let (v, end) = match (toks.get(d), toks.get(d + 1)) {
                (Some(Token::SingleQuotedString(s)), _) => (s.clone(), d),
                (Some(Token::Placeholder(p)), _) => (p.clone(), d), // an unbound `:param` of a view
                (Some(Token::Colon), Some(Token::Word(w))) => (format!(":{}", w.value), d + 1),
                (Some(Token::Colon), other) => {
                    return Err(Error::Sql(format!(
                        "FOR VERSION AS OF : needs a parameter name, got {other:?}"
                    )));
                }
                (Some(Token::Number(n, _)), _) => (
                    n.parse::<u64>()
                        .map_err(|_| Error::Sql(format!("bad snapshot {n}")))?
                        .to_string(),
                    d,
                ),
                (other, _) => {
                    return Err(Error::Sql(format!(
                        "FOR VERSION AS OF needs a job/call id or snapshot number, got {other:?}"
                    )));
                }
            };
            while out.last().is_some_and(|s| s.trim().is_empty()) {
                out.pop();
            }
            // The table name: the last token, and `.`-joined ones before it.
            let mut parts: Vec<String> = Vec::new();
            while out
                .last()
                .is_some_and(|last| last == "." || parts.last().is_none_or(|p| p == "."))
            {
                parts.extend(out.pop());
            }
            let table: String = parts.iter().rev().map(|p| p.trim_matches('"')).collect();
            if table.is_empty() {
                return Err(Error::Sql("FOR VERSION AS OF without a table".into()));
            }
            out.push(format!("\"{table}@@{}\"", v.replace('"', "\"\"")));
            i = end + 1;
        } else if let (Token::Period, Some(Token::Word(w)), true) = (
            &toks[i],
            toks.get(i + 1),
            out.last().is_some_and(|s| s == "]"),
        ) {
            out.push(format!("[{}]", quote(&w.value, '\'')));
            i += 2;
        } else {
            out.push(token_sql(&toks[i]));
            i += 1;
        }
    }
    Ok(out.concat())
}

/// External names (`iceberg.db.events`, `delta."<path>"`) after FROM/JOIN as one quoted name.
fn quote_external(toks: Vec<Token>) -> Vec<Token> {
    let mut out: Vec<Token> = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let last = out
            .iter()
            .rev()
            .find(|t| !matches!(t, Token::Whitespace(_)));
        let after_from = is_kw(last, Keyword::FROM) || is_kw(last, Keyword::JOIN);
        let external = matches!(&toks[i], Token::Word(w) if w.quote_style.is_none()
            && crate::sql::external::parse_external(&format!("{}.x", w.value)).is_some())
            && matches!(toks.get(i + 1), Some(Token::Period));
        if !(after_from && external) {
            out.push(toks[i].clone());
            i += 1;
            continue;
        }
        let mut name = String::new();
        loop {
            match toks.get(i) {
                Some(Token::Word(w)) if name.is_empty() || name.ends_with('.') => {
                    name.push_str(&w.value)
                }
                Some(Token::Period) if !name.ends_with('.') => name.push('.'),
                _ => break,
            }
            i += 1;
        }
        out.push(Token::Word(Word {
            value: name,
            quote_style: Some('"'),
            keyword: Keyword::NoKeyword,
        }));
    }
    out
}

/// Today's `literal` (`S/sql/rewrite.rs:40-51`) as SQL text.
fn literal(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "NULL".into(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => quote(s, '\''),
        serde_json::Value::Array(a) => format!(
            "make_array({})",
            a.iter().map(literal).collect::<Vec<_>>().join(", ")
        ),
        serde_json::Value::Object(_) => quote(&v.to_string(), '\''),
    }
}

/// The parameter a placeholder names: `?` counts up from 1, `$n`, `:name`.
fn param<'a>(params: &'a Params, p: &str, next: &mut usize) -> Result<&'a serde_json::Value> {
    let missing = |what: String| Error::Sql(format!("missing parameter {what}"));
    let n = p.strip_prefix('$').and_then(|n| n.parse::<usize>().ok());
    match (params, p) {
        (Params::Positional(v), "?") => {
            *next += 1;
            v.get(*next - 1).ok_or_else(|| missing(next.to_string()))
        }
        (Params::Positional(v), p) if n.is_some() => v
            .get(n.unwrap_or(0).wrapping_sub(1))
            .ok_or_else(|| missing(p.to_string())),
        (Params::Named(m), p) if p.starts_with(':') => {
            m.get(&p[1..]).ok_or_else(|| missing(p.to_string()))
        }
        (Params::Named(m), p) if p.starts_with('$') => m
            .get(&p[1..])
            .ok_or_else(|| missing(format!(":{}", &p[1..]))),
        (_, p) => Err(missing(p.to_string())),
    }
}

fn brk<T>(r: Result<T>, then: impl FnOnce(T)) -> ControlFlow<Error> {
    match r {
        Ok(x) => {
            then(x);
            ControlFlow::Continue(())
        }
        Err(e) => ControlFlow::Break(e),
    }
}

/// Replaces each placeholder by the AST literal of its JSON value (DataFusion plans those to
/// `ScalarValue`s), and any `"<t>@@?"`, `"<t>@@$n"`, or `"<t>@@:name"` version name by its
/// bound id in exact SQL AST order. Errors: today's "missing parameter <n>" / ":<name>".
pub fn bind_params(stmt: &mut Statement, params: &Params) -> Result<()> {
    let Some(s) = inner_mut(stmt) else {
        return Ok(());
    };
    struct Binder<'a> {
        params: &'a Params,
        next: usize,
    }
    impl VisitorMut for Binder<'_> {
        type Break = Error;

        fn pre_visit_relation(&mut self, r: &mut ObjectName) -> ControlFlow<Error> {
            let [ObjectNamePart::Identifier(i)] = r.0.as_mut_slice() else {
                return ControlFlow::Continue(());
            };
            let Some((table, v)) = i
                .value
                .split_once("@@")
                .filter(|(_, v)| *v == "?" || v.starts_with(':') || v.starts_with('$'))
            else {
                return ControlFlow::Continue(());
            };
            let table = table.to_string();
            let id = param(self.params, v, &mut self.next).map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v.to_string().trim_matches('"').to_string())
            });
            brk(id, |id| i.value = format!("{table}@@{id}"))
        }

        fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Error> {
            let Expr::Value(v) = e else {
                return ControlFlow::Continue(());
            };
            let Value::Placeholder(p) = &v.value else {
                return ControlFlow::Continue(());
            };
            let parse = |text: String| {
                Parser::new(&GenericDialect {})
                    .try_with_sql(&text)
                    .and_then(|mut p| p.parse_expr())
                    .map_err(Error::sql)
            };
            let bound = param(self.params, p, &mut self.next).and_then(|v| parse(literal(v)));
            brk(bound, |x| *e = x)
        }
    }
    let mut binder = Binder { params, next: 0 };
    match s.visit(&mut binder) {
        ControlFlow::Break(e) => Err(e),
        ControlFlow::Continue(()) => Ok(()),
    }
}

/// Name under which the engine registers `table` at `version`.
pub fn versioned_name(table: &str, version: &VersionRef) -> String {
    match version {
        VersionRef::Version(n) => format!("{table}@@{n}"),
        VersionRef::Job(s) | VersionRef::Call(s) | VersionRef::Tag(s) => format!("{table}@@{s}"),
    }
}

/// The table and version a `versioned_name` stands for. `job-…` → `Job`, `call-…` →
/// `Call`, a number → `Version`; any other text is carried as `Tag` and refused by the
/// engine with today's text ("not a job or call id"). plan gap: fg-protocol's `VersionRef`
/// has no variant for an unknown id, so `Tag` carries it.
pub fn split_versioned(name: &str) -> Option<(String, VersionRef)> {
    let (table, v) = name.rsplit_once("@@")?;
    let version = match v.parse::<u64>() {
        Ok(n) => VersionRef::Version(n),
        Err(_) if v.starts_with("job-") => VersionRef::Job(v.to_string()),
        Err(_) if v.starts_with("call-") => VersionRef::Call(v.to_string()),
        Err(_) => VersionRef::Tag(v.to_string()),
    };
    Some((table.to_string(), version))
}

pub(crate) fn single_name(r: &ObjectName) -> String {
    let part = |p: &ObjectNamePart| match p {
        ObjectNamePart::Identifier(i) => i.value.clone(),
        other => other.to_string(),
    };
    r.0.iter().map(part).collect::<Vec<_>>().join(".")
}

/// The relations of the statement, each once, in query order, mapped by `f` (None: skipped).
fn relations<T: PartialEq>(s: &ast::Statement, f: impl Fn(String) -> Option<T>) -> Vec<T> {
    let mut found = Vec::new();
    let _ = visit_relations(s, |r: &ObjectName| {
        if let Some(t) = f(single_name(r))
            && !found.contains(&t)
        {
            found.push(t);
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

/// Every versioned reference of the statement (named in place by `prepare` as
/// `versioned_name`), with its table and version, in query order.
pub fn rewrite_versions(stmt: &mut Statement) -> Result<Vec<(String, VersionRef)>> {
    Ok(inner(stmt)
        .map(|s| relations(s, |n| split_versioned(&n)))
        .unwrap_or_default())
}

/// Key of a view: the bound statement printed, unquoted identifiers (and keywords) folded to
/// lower case, so whitespace, comments and case are not its code; params are part of it.
pub fn normalized_sql(stmt: &Statement) -> String {
    let printed = stmt.to_string();
    let Ok(toks) = tokens(&printed) else {
        return printed;
    };
    let fold = |t: &Token| match t {
        Token::Word(w) if w.quote_style.is_none() => w.value.to_lowercase(),
        t => token_sql(t),
    };
    toks.iter().map(fold).collect()
}

/// Names its own `WITH` clauses define.
struct Ctes(BTreeSet<String>);

impl Visitor for Ctes {
    type Break = ();
    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        self.0.extend(
            q.with
                .iter()
                .flat_map(|w| w.cte_tables.iter().map(|c| c.alias.name.value.clone())),
        );
        ControlFlow::Continue(())
    }
}

/// The project tables the statement reads (FROM/JOIN relations), in order, without its
/// `WITH` names, tables read only at a pinned version (`@@`) and external tables (spec 4.7).
pub fn referenced_tables(stmt: &Statement) -> Vec<String> {
    let Some(s) = inner(stmt) else { return vec![] };
    let mut ctes = Ctes(BTreeSet::new());
    let _ = s.visit(&mut ctes);
    relations(s, |n| {
        (!n.contains("@@")
            && !ctes.0.contains(&n)
            && crate::sql::external::parse_external(&n).is_none())
        .then_some(n)
    })
}

/// The identifiers a query names (unquoted ones lowercased, as DataFusion reads them), and
/// `*` for a `*` or `t.*` select item. `fg graph` gives a view's edges from them.
pub fn identifiers(stmt: &Statement) -> BTreeSet<String> {
    let all = tokens(&stmt.to_string()).unwrap_or_default();
    let toks: Vec<Token> = all
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    let star = |i: usize| {
        i == 0
            || matches!(&toks[i - 1], Token::Comma | Token::Period)
            || is_kw(toks.get(i - 1), Keyword::SELECT)
    };
    let name = |(i, t): (usize, &Token)| match t {
        Token::Word(w) if w.quote_style.is_some() => Some(w.value.clone()),
        Token::Word(w) => Some(w.value.to_lowercase()),
        Token::Mul if star(i) => Some("*".into()),
        _ => None,
    };
    toks.iter().enumerate().filter_map(name).collect()
}

/// The SQL of the writers of a table that copy other tables' rows: one arm per writer,
/// `(name, table, column, rank)`, in rank order (kept, `S/sql/rewrite.rs:264`).
pub fn sources_sql<'a>(
    arms: impl IntoIterator<Item = (&'a str, &'a str, Option<&'a str>, u64)>,
) -> String {
    let arm = |(name, table, column, rank): (&str, &str, Option<&str>, u64)| {
        let lit = name.replace('\'', "''");
        let (value, exclude) = match column {
            Some(c) => (
                format!("{} AS value, ", quote(c, '"')),
                format!("_id, {}", quote(c, '"')),
            ),
            None => (String::new(), "_id".to_string()),
        };
        format!(
            "SELECT '{lit}:' || _id AS _id, _id AS _parent, '{lit}' AS _source, \
             array_prepend(CAST({rank} AS BIGINT), _pos) AS __fg_pos, {value}* EXCLUDE ({exclude}) \
             FROM {}",
            quote(table, '"')
        )
    };
    arms.into_iter()
        .map(arm)
        .collect::<Vec<_>>()
        .join(" UNION ALL BY NAME ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::engine::parse;

    #[test]
    fn prepare_names_versions_and_externals() {
        assert_eq!(
            prepare(
                "SELECT * FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF 'call-1')"
            )
            .unwrap(),
            "SELECT * FROM t WHERE _id NOT IN (SELECT _id FROM \"t@@call-1\")"
        );
        assert_eq!(
            prepare("select * from iceberg.db.events for version as of 8812").unwrap(),
            "select * from \"iceberg.db.events@@8812\""
        );
        assert_eq!(
            prepare("SELECT * FROM t ORDER BY eval.metrics[1].value").unwrap(),
            "SELECT * FROM t ORDER BY eval.metrics[1]['value']"
        );
    }

    #[test]
    fn binds_placeholders_and_keys_views() {
        let mut named = std::collections::BTreeMap::new();
        named.insert("split".to_string(), serde_json::json!("o'k"));
        let mut s = parse("SELECT * FROM t WHERE s = :split").unwrap();
        bind_params(&mut s, &Params::Named(named)).unwrap();
        assert!(s.to_string().contains("'o''k'"), "{s}");
        let a = normalized_sql(&parse("SELECT _id, x * 2 AS y FROM t WHERE x > 1").unwrap());
        let b = normalized_sql(&parse("select _id,\n x*2 as y -- c\n from t where x > 1").unwrap());
        assert_eq!(a, b);
    }

    #[test]
    fn finds_inputs() {
        let s = parse(
            "WITH w AS (SELECT _id FROM u) SELECT c._id FROM cut_parts c JOIN w ON c._id = w._id \
             UNION ALL SELECT _id FROM t FOR VERSION AS OF 'job-1'",
        )
        .unwrap();
        let mut found = referenced_tables(&s);
        found.sort();
        assert_eq!(found, vec!["cut_parts".to_string(), "u".to_string()]);
    }
}
