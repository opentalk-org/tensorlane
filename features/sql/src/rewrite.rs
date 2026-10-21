//! Text-level rewrites done before DataFusion parses a query: binding parameters and
//! turning `t FOR VERSION AS OF <ref>` into a relation name the engine registers.

use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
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
                let version = match toks.get(d) {
                    Some(Token::SingleQuotedString(s)) => VersionRef::Id(s.clone()),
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
                i = d + 1;
                continue;
            }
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
            && crate::external::parse_external(&format!("{}.x", w.value)).is_some())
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
                    Some(Token::Word(w))
                        if w.keyword == Keyword::NoKeyword
                            || w.quote_style.is_some()
                            || name.ends_with('.') =>
                    {
                        name.push_str(&w.value)
                    }
                    Some(Token::Period) if !name.is_empty() => name.push('.'),
                    _ => break,
                }
                j += 1;
            }
            let base = name.split("@@").next().unwrap_or_default().to_string();
            if !base.is_empty()
                && !base.ends_with('.')
                && crate::external::parse_external(&base).is_none()
                && !names.contains(&base)
            {
                names.push(base);
            }
            i = j;
            continue;
        }
        i += 1;
    }
    Ok(names)
}

/// Why a view must wait for complete inputs (design §3.7), or `None` when it is row-local
/// over its inputs taken one at a time: filters, projections, `UNION ALL`, and joins (a join
/// waits only when two of its inputs are live, which the caller decides).
pub fn set_based_reason(sql: &str) -> Result<Option<&'static str>> {
    const AGGREGATES: [&str; 12] = [
        "count",
        "sum",
        "avg",
        "min",
        "max",
        "array_agg",
        "string_agg",
        "median",
        "stddev",
        "variance",
        "bool_and",
        "bool_or",
    ];
    let (sql, _) = rewrite_versions(sql)?;
    let toks: Vec<Token> = tokens(&sql)?
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect();
    for (i, t) in toks.iter().enumerate() {
        let Token::Word(w) = t else { continue };
        let next = toks.get(i + 1);
        let reason = match w.keyword {
            Keyword::GROUP if is_kw(next, Keyword::BY) => Some("GROUP BY"),
            Keyword::ORDER if is_kw(next, Keyword::BY) => Some("ORDER BY"),
            Keyword::DISTINCT => Some("DISTINCT"),
            Keyword::OVER => Some("a window function"),
            Keyword::LIMIT => Some("LIMIT"),
            Keyword::UNION if !is_kw(next, Keyword::ALL) => Some("UNION (without ALL)"),
            Keyword::INTERSECT | Keyword::EXCEPT => Some("INTERSECT / EXCEPT"),
            _ if w.quote_style.is_none()
                && matches!(next, Some(Token::LParen))
                && AGGREGATES.contains(&w.value.to_lowercase().as_str()) =>
            {
                Some("an aggregate")
            }
            _ => None,
        };
        if reason.is_some() {
            return Ok(reason);
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_row_local_and_set_based_sql() {
        assert_eq!(
            set_based_reason("SELECT _id, a FROM t WHERE a > 1 UNION ALL SELECT _id, a FROM u")
                .unwrap(),
            None
        );
        assert_eq!(
            set_based_reason(
                "SELECT * FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF 'call-1')"
            )
            .unwrap(),
            None
        );
        assert_eq!(
            set_based_reason("SELECT DISTINCT c AS _id FROM t").unwrap(),
            Some("DISTINCT")
        );
        assert_eq!(
            set_based_reason("SELECT k AS _id, count(*) FROM t GROUP BY k").unwrap(),
            Some("GROUP BY")
        );
        assert_eq!(
            set_based_reason("SELECT * FROM t ORDER BY x LIMIT 1").unwrap(),
            Some("ORDER BY")
        );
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
    fn finds_inputs() {
        let t = referenced_tables("SELECT c._id FROM cut_parts c JOIN recordings r ON c._parent = r._id UNION ALL SELECT _id FROM fg.jobs").unwrap();
        assert_eq!(t, vec!["cut_parts", "recordings", "fg.jobs"]);
        let t = referenced_tables("SELECT _id FROM t WHERE _id NOT IN (SELECT _id FROM t FOR VERSION AS OF 'job-1') UNION ALL SELECT id AS _id FROM iceberg.db.e FOR VERSION AS OF 2").unwrap();
        assert_eq!(t, vec!["t"]);
    }
}
