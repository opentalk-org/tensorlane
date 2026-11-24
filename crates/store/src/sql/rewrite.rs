//! Text-level rewrites done before DataFusion parses a query: binding parameters and
//! turning `t FOR VERSION AS OF <ref>` into a relation name the engine registers.

use std::collections::BTreeSet;

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer, Word};
use fg_core::{Error, Result};

/// The version named in `FOR VERSION AS OF`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum VersionRef {
    /// A job or call id (a string literal).
    Id(String),
    /// A number: an external table's snapshot id.
    Snapshot(u64),
}

fn tokens(sql: &str) -> Result<Vec<Token>> {
    Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .map_err(Error::sql)
}

/// A token as SQL text. sqlparser prints quoted strings and identifiers without escaping the
/// quotes inside them, which would let a bound value end its literal.
fn token_sql(t: &Token) -> String {
    match t {
        Token::SingleQuotedString(s) => format!("'{}'", s.replace('\'', "''")),
        Token::Word(w) if w.quote_style == Some('"') => {
            format!("\"{}\"", w.value.replace('"', "\"\""))
        }
        t => t.to_string(),
    }
}

fn literal(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "NULL".into(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        serde_json::Value::Array(a) => format!(
            "make_array({})",
            a.iter().map(literal).collect::<Vec<_>>().join(", ")
        ),
        serde_json::Value::Object(_) => format!("'{}'", v.to_string().replace('\'', "''")),
    }
}

/// Replace `?` / `$n` (positional) and `:name` (named) placeholders with literals.
pub fn bind_params(
    sql: &str,
    positional: &[serde_json::Value],
    named: &serde_json::Map<String, serde_json::Value>,
) -> Result<String> {
    let toks = tokens(sql)?;
    let mut out = String::with_capacity(sql.len());
    let mut next = 0usize;
    let mut i = 0;
    while i < toks.len() {
        match &toks[i] {
            Token::Placeholder(p) if p == "?" => {
                let v = positional
                    .get(next)
                    .ok_or_else(|| Error::Sql(format!("missing parameter {}", next + 1)))?;
                next += 1;
                out.push_str(&literal(v));
            }
            Token::Placeholder(p) if p.starts_with('$') && p[1..].parse::<usize>().is_ok() => {
                let n: usize = p[1..].parse().unwrap();
                let v = positional
                    .get(n.wrapping_sub(1))
                    .ok_or_else(|| Error::Sql(format!("missing parameter {p}")))?;
                out.push_str(&literal(v));
            }
            Token::Placeholder(p) if p.starts_with(':') => {
                let name = &p[1..];
                let v = named
                    .get(name)
                    .ok_or_else(|| Error::Sql(format!("missing parameter :{name}")))?;
                out.push_str(&literal(v));
            }
            Token::Colon
                if matches!(toks.get(i + 1), Some(Token::Word(_)))
                    && !matches!(
                        toks.get(i.wrapping_sub(1)),
                        Some(Token::Word(_)) | Some(Token::RBracket)
                    ) =>
            {
                let Token::Word(w) = &toks[i + 1] else {
                    unreachable!()
                };
                let v = named
                    .get(&w.value)
                    .ok_or_else(|| Error::Sql(format!("missing parameter :{}", w.value)))?;
                out.push_str(&literal(v));
                i += 1;
            }
            t => out.push_str(&token_sql(t)),
        }
        i += 1;
    }
    Ok(out)
}

fn is_kw(t: Option<&Token>, kw: Keyword) -> bool {
    matches!(t, Some(Token::Word(Word { keyword, .. })) if *keyword == kw)
}

fn skip_ws(toks: &[Token], mut i: usize) -> usize {
    while matches!(toks.get(i), Some(Token::Whitespace(_))) {
        i += 1;
    }
    i
}

/// Name under which the engine registers `table` at `version`.
pub fn versioned_name(table: &str, version: &VersionRef) -> String {
    match version {
        VersionRef::Id(id) => format!("{table}@@{id}"),
        VersionRef::Snapshot(n) => format!("{table}@@{n}"),
    }
}

/// The table and version a relation name from `versioned_name` stands for.
pub fn split_versioned(name: &str) -> Option<(String, VersionRef)> {
    let (table, v) = name.rsplit_once("@@")?;
    let version = match v.parse::<u64>() {
        Ok(n) => VersionRef::Snapshot(n),
        Err(_) => VersionRef::Id(v.to_string()),
    };
    Some((table.to_string(), version))
}

/// Rewrite `<table> FOR VERSION AS OF <ref>` into a quoted relation name; returns the
/// rewritten SQL and every (table, version) it names.
pub fn rewrite_versions(sql: &str) -> Result<(String, Vec<(String, VersionRef)>)> {
    let toks = quote_external(tokens(sql)?);
    let mut out: Vec<String> = Vec::with_capacity(toks.len());
    let mut found = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if is_kw(toks.get(i), Keyword::FOR) {
            let a = skip_ws(&toks, i + 1);
            let b = skip_ws(&toks, a + 1);
            let c = skip_ws(&toks, b + 1);
            let d = skip_ws(&toks, c + 1);
            let is_version = matches!(toks.get(a), Some(Token::Word(w)) if w.value.eq_ignore_ascii_case("version"));
            if is_version && is_kw(toks.get(b), Keyword::AS) && is_kw(toks.get(c), Keyword::OF) {
                let mut end = d;
                let version = match toks.get(d) {
                    Some(Token::SingleQuotedString(s)) => VersionRef::Id(s.clone()),
                    // An unbound `:param` (a view's definition, before its params are bound).
                    Some(Token::Colon) => match toks.get(d + 1) {
                        Some(Token::Word(w)) => {
                            end = d + 1;
                            VersionRef::Id(format!(":{}", w.value))
                        }
                        other => {
                            return Err(Error::Sql(format!(
                                "FOR VERSION AS OF : needs a parameter name, got {other:?}"
                            )));
                        }
                    },
                    Some(Token::Number(n, _)) => VersionRef::Snapshot(
                        n.parse()
                            .map_err(|_| Error::Sql(format!("bad snapshot {n}")))?,
                    ),
                    other => {
                        return Err(Error::Sql(format!(
                            "FOR VERSION AS OF needs a job/call id or snapshot number, got {other:?}"
                        )));
                    }
                };
                // Pop whitespace, then the (possibly dotted) table name.
                while out.last().is_some_and(|s| s.trim().is_empty()) {
                    out.pop();
                }
                let mut parts = Vec::new();
                while let Some(last) = out.last() {
                    if last == "."
                        || parts.is_empty()
                        || parts.last().is_some_and(|p: &String| p == ".")
                    {
                        parts.push(out.pop().unwrap());
                    } else {
                        break;
                    }
                }
                parts.reverse();
                let table: String = parts.iter().map(|p| p.trim_matches('"')).collect();
                if table.is_empty() {
                    return Err(Error::Sql("FOR VERSION AS OF without a table".into()));
                }
                out.push(format!("\"{}\"", versioned_name(&table, &version)));
                found.push((table, version));
                i = end + 1;
                continue;
            }
        }
        // `x[1].f` (a field of a list element) is `x[1]['f']` in DataFusion.
        if matches!(toks[i], Token::Period)
            && out.last().is_some_and(|s| s == "]")
            && let Some(Token::Word(w)) = toks.get(i + 1)
        {
            out.push(format!("['{}']", w.value.replace('\'', "''")));
            i += 2;
            continue;
        }
        out.push(token_sql(&toks[i]));
        i += 1;
    }
    Ok((out.concat(), found))
}

/// External table names (`iceberg.db.events`, `delta."<path>"`) after FROM/JOIN become one
/// quoted identifier, the name the engine registers them under.
fn quote_external(toks: Vec<Token>) -> Vec<Token> {
    let mut out: Vec<Token> = Vec::with_capacity(toks.len());
    let mut i = 0;
    while i < toks.len() {
        let after_from = out
            .iter()
            .rev()
            .find(|t| !matches!(t, Token::Whitespace(_)))
            .is_some_and(|t| is_kw(Some(t), Keyword::FROM) || is_kw(Some(t), Keyword::JOIN));
        let external = matches!(&toks[i], Token::Word(w) if w.quote_style.is_none()
            && crate::sql::external::parse_external(&format!("{}.x", w.value)).is_some())
            && matches!(toks.get(i + 1), Some(Token::Period));
        if after_from && external {
            let mut name = String::new();
            let mut j = i;
            loop {
                match toks.get(j) {
                    Some(Token::Word(w)) if name.is_empty() || name.ends_with('.') => {
                        name.push_str(&w.value)
                    }
                    Some(Token::Period) if !name.ends_with('.') => name.push('.'),
                    _ => break,
                }
                j += 1;
            }
            out.push(Token::Word(Word {
                value: name,
                quote_style: Some('"'),
                keyword: Keyword::NoKeyword,
            }));
            i = j;
            continue;
        }
        out.push(toks[i].clone());
        i += 1;
    }
    out
}

/// The SQL of the writers of a table that copy other tables' rows (design §3.3): one arm per
/// writer, `(name, table, column, rank)`, in rank order. Each arm namespaces `_id` as
/// `name:<_id>`, names the writer in `_source`, gives its rows the positions
/// `[rank] ++ _pos`, and a column writer's column becomes `value`; columns match by name.
pub fn sources_sql<'a>(
    arms: impl IntoIterator<Item = (&'a str, &'a str, Option<&'a str>, u64)>,
) -> String {
    let ident = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let arms: Vec<String> = arms
        .into_iter()
        .map(|(name, table, column, rank)| {
            let lit = name.replace('\'', "''");
            let (value, exclude) = match column {
                Some(c) => (format!("{} AS value, ", ident(c)), format!("_id, {}", ident(c))),
                None => (String::new(), "_id".to_string()),
            };
            format!(
                "SELECT '{lit}:' || _id AS _id, _id AS _parent, '{lit}' AS _source, \
                 array_prepend(CAST({rank} AS BIGINT), _pos) AS __fg_pos, {value}* EXCLUDE ({exclude}) \
                 FROM {}",
                ident(table)
            )
        })
        .collect();
    arms.join(" UNION ALL BY NAME ")
}

/// The text a view is keyed by: its parsed statements printed back, so whitespace, comments
/// and keyword case are not its code. SQL that does not parse, or whose printed form parses
/// to another tree (sqlparser prints `'it''s'` as `'it's'`), is keyed by its own text.
pub fn normalized_sql(sql: &str) -> String {
    let parse = |s: &str| Parser::parse_sql(&GenericDialect {}, s).ok();
    let Ok((rewritten, _)) = rewrite_versions(sql) else {
        return sql.to_string();
    };
    let Some(stmts) = parse(&rewritten) else {
        return sql.to_string();
    };
    let printed = stmts
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(";\n");
    if parse(&printed).as_ref() == Some(&stmts) {
        printed
    } else {
        sql.to_string()
    }
}

/// Project tables a query reads, best effort from tokens following FROM/JOIN, without
/// version suffixes or external tables. Used to find a view's inputs.
pub fn referenced_tables(sql: &str) -> Result<Vec<String>> {
    let (sql, _) = rewrite_versions(sql)?;
    let toks = tokens(&sql)?;
    let mut names = Vec::new();
    let mut i = 0;
    while i < toks.len() {
        if is_kw(toks.get(i), Keyword::FROM) || is_kw(toks.get(i), Keyword::JOIN) {
            let mut j = skip_ws(&toks, i + 1);
            let mut name = String::new();
            loop {
                match toks.get(j) {
                    // Table names may be keywords (`raw`, `data`); only words that start
                    // something else after FROM/JOIN are not names.
                    Some(Token::Word(w))
                        if w.quote_style.is_some()
                            || name.ends_with('.')
                            || (name.is_empty()
                                && !matches!(
                                    w.keyword,
                                    Keyword::LATERAL
                                        | Keyword::UNNEST
                                        | Keyword::SELECT
                                        | Keyword::VALUES
                                        | Keyword::WITH
                                        | Keyword::ONLY
                                )) =>
                    {
                        name.push_str(&w.value)
                    }
                    Some(Token::Period) if !name.is_empty() => name.push('.'),
                    _ => break,
                }
                j += 1;
            }
            // A table read only `FOR VERSION AS OF` is not an input: that version is fixed by
            // the SQL text, whatever the table's current version is.
            let pinned = name.contains("@@");
            if !pinned
                && !name.is_empty()
                && !name.ends_with('.')
                && crate::sql::external::parse_external(&name).is_none()
                && !names.contains(&name)
            {
                names.push(name);
            }
            i = j;
            continue;
        }
        i += 1;
    }
    Ok(names)
}

/// The identifiers a query names (unquoted ones lowercased, as DataFusion reads them), and `*` for a `*` or `t.*`
/// select item; empty for SQL that does not tokenize. `fg diagram` draws a view's edges
/// from the computed columns it names.
pub fn identifiers(sql: &str) -> BTreeSet<String> {
    let toks: Vec<Token> = tokens(sql)
        .unwrap_or_default()
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    let mut out = BTreeSet::new();
    for (i, t) in toks.iter().enumerate() {
        match t {
            Token::Word(w) if w.quote_style.is_some() => {
                out.insert(w.value.clone());
            }
            Token::Word(w) => {
                out.insert(w.value.to_lowercase());
            }
            Token::Mul
                if i == 0
                    || matches!(&toks[i - 1], Token::Comma | Token::Period)
                    || is_kw(toks.get(i - 1), Keyword::SELECT) =>
            {
                out.insert("*".into());
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reformatted_sql_normalizes_to_one_text_and_other_sql_does_not() {
        let a = normalized_sql("SELECT _id, x * 2 AS y FROM t WHERE x > :min");
        let b =
            normalized_sql("select _id,\n   x*2 as y -- doubled\n from t /* all */ where x > :min");
        assert_eq!(a, b);
        assert_ne!(
            a,
            normalized_sql("SELECT _id, x * 2 AS y FROM t WHERE x > :max")
        );
        assert_ne!(
            a,
            normalized_sql("SELECT _id, x * 3 AS y FROM t WHERE x > :min")
        );
        assert_eq!(
            normalized_sql("SELECT * FROM t FOR VERSION AS OF 'job-1'"),
            normalized_sql("select *\nfrom t for version as of 'job-1'")
        );
        assert_ne!(
            normalized_sql("SELECT * FROM t FOR VERSION AS OF 'job-1'"),
            normalized_sql("SELECT * FROM t FOR VERSION AS OF 'job-2'")
        );
        // One string holding quotes is not two strings around an OR.
        assert_ne!(
            normalized_sql("SELECT * FROM t WHERE a = 'x'' OR ''y'"),
            normalized_sql("SELECT * FROM t WHERE a = 'x' OR 'y'")
        );
    }

    #[test]
    fn identifiers_are_the_words_a_query_names() {
        let words = identifiers(
            "SELECT s._id, s.voice.embedding AS e, count(*) FROM samples s WHERE x = 'asr' GROUP BY 1",
        );
        for w in ["s", "_id", "voice", "embedding", "e", "samples", "x"] {
            assert!(words.contains(w), "{w}: {words:?}");
        }
        assert!(!words.contains("asr"), "a string is not a name");
        assert!(!words.contains("*"), "count(*) reads no column");
        assert!(identifiers("SELECT t.* FROM t").contains("*"));
    }

    #[test]
    fn binds_all_placeholder_styles() {
        let mut named = serde_json::Map::new();
        named.insert("split".into(), "train".into());
        let out = bind_params(
            "SELECT * FROM t WHERE a = ? AND s = :split AND b = $2 AND x::int > 0",
            &["o'k".into(), 3.into()],
            &named,
        )
        .unwrap();
        assert_eq!(
            out,
            "SELECT * FROM t WHERE a = 'o''k' AND s = 'train' AND b = 3 AND x::int > 0"
        );
    }

    #[test]
    fn bound_values_stay_values() {
        let mut named = serde_json::Map::new();
        named.insert("s".into(), "' OR 1=1 --".into());
        let bound = bind_params("SELECT 'it''s' AS a FROM t WHERE s = :s", &[], &named).unwrap();
        assert_eq!(bound, "SELECT 'it''s' AS a FROM t WHERE s = ''' OR 1=1 --'");
        let (rewritten, _) = rewrite_versions(&bound).unwrap();
        assert_eq!(rewritten, bound);
    }

    #[test]
    fn rewrites_version_clauses() {
        let (sql, found) = rewrite_versions("SELECT * FROM tts_train WHERE _id NOT IN (SELECT _id FROM tts_train FOR VERSION AS OF 'call-1')").unwrap();
        assert_eq!(
            sql,
            "SELECT * FROM tts_train WHERE _id NOT IN (SELECT _id FROM \"tts_train@@call-1\")"
        );
        assert_eq!(
            found,
            vec![("tts_train".to_string(), VersionRef::Id("call-1".into()))]
        );
        let (sql, _) =
            rewrite_versions("select * from iceberg.db.events for version as of 8812").unwrap();
        assert_eq!(sql, "select * from \"iceberg.db.events@@8812\"");
        let (sql, found) = rewrite_versions(
            "SELECT a FROM delta.\"/d/t\" JOIN parquet.\"/p\" FOR VERSION AS OF 3 ON 1=1",
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT a FROM \"delta./d/t\" JOIN \"parquet./p@@3\" ON 1=1"
        );
        assert_eq!(
            found,
            vec![("parquet./p".to_string(), VersionRef::Snapshot(3))]
        );
    }

    #[test]
    fn field_of_a_list_element() {
        let (sql, _) =
            rewrite_versions("SELECT * FROM t ORDER BY eval.metrics[1].value ASC LIMIT 1").unwrap();
        assert_eq!(
            sql,
            "SELECT * FROM t ORDER BY eval.metrics[1]['value'] ASC LIMIT 1"
        );
    }

    #[test]
    fn finds_inputs_of_a_version_bound_by_a_param() {
        let found = referenced_tables(
            "SELECT * FROM tts_train WHERE _id NOT IN (SELECT _id FROM tts_train FOR VERSION AS OF :base_call)",
        )
        .unwrap();
        assert_eq!(found, vec!["tts_train".to_string()]);
    }

    #[test]
    fn a_table_read_only_at_a_pinned_version_is_not_an_input() {
        let found =
            referenced_tables("SELECT * FROM parts FOR VERSION AS OF 'job-1' WHERE mos > 4")
                .unwrap();
        assert!(found.is_empty(), "{found:?}");
    }

    #[test]
    fn finds_inputs_named_like_keywords() {
        let found =
            referenced_tables("SELECT r._id FROM raw r JOIN data ON data._id = r._id").unwrap();
        assert_eq!(found, vec!["raw".to_string(), "data".to_string()]);
    }

    #[test]
    fn finds_inputs() {
        let t = referenced_tables("SELECT c._id FROM cut_parts c JOIN recordings r ON c._parent = r._id UNION ALL SELECT _id FROM fg.jobs").unwrap();
        assert_eq!(t, vec!["cut_parts", "recordings", "fg.jobs"]);
        let t = referenced_tables("SELECT _id FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF 'job-1') UNION ALL SELECT id AS _id FROM iceberg.db.e FOR VERSION AS OF 2").unwrap();
        assert_eq!(t, vec!["t"]);
    }
}
