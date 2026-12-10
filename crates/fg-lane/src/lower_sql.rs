//! SQL view canonicalization for variable-name-independent structural hashing.

use fg_logic::ir::{GraphSpec, Name};
use fg_model::ids::Key;
use std::collections::{BTreeMap, BTreeSet};

use crate::lower_hash::{hash_table_ref, resolve_table_col};

fn is_sys_col(c: &str) -> bool {
    matches!(c.to_ascii_lowercase().as_str(), "_id" | "_pos" | "_rowaddr" | "_job" | "_parent")
}

fn view_select_col_ord(sql: &str, col: &str) -> Option<usize> {
    use lance::deps::datafusion::sql::sqlparser::{
        ast::{Expr, SelectItem, SetExpr, Statement},
        dialect::GenericDialect,
        parser::Parser,
    };
    let stmts = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [Statement::Query(q)] = stmts.as_slice() else { return None };
    let SetExpr::Select(sel) = q.body.as_ref() else { return None };
    for (idx, item) in sel.projection.iter().enumerate() {
        let out_name = match item {
            SelectItem::ExprWithAlias { alias, .. } => Some(alias.value.as_str()),
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id.value.as_str()),
            SelectItem::UnnamedExpr(Expr::CompoundIdentifier(ids)) => ids.last().map(|i| i.value.as_str()),
            _ => None,
        };
        if out_name.is_some_and(|n| n.eq_ignore_ascii_case(col)) {
            return Some(idx);
        }
    }
    None
}

fn resolve_table_hash(
    tbl: &str,
    graph: &GraphSpec,
    keep: &fg_logic::value_edge::KeepMap,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    hash_table_ref(tbl, graph, keep, memo, visiting, roots)
}

pub(crate) fn skip_sql_string(bytes: &[u8], mut i: usize) -> usize {
    i += 1;
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            if bytes.get(i) == Some(&b'\'') {
                i += 1;
                continue;
            }
            break;
        }
        i += 1;
    }
    i
}

/// Canonicalizes SQL view text by replacing table names, table aliases, qualified `tbl.col`, and
/// derived column references with structural hashes (while skipping SQL string literals verbatim).
pub(crate) fn canonicalize_view_sql(
    raw_sql: &str,
    graph: &GraphSpec,
    keep: &fg_logic::value_edge::KeepMap,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    use lance::deps::datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let parsed_buf = match Parser::parse_sql(&GenericDialect {}, raw_sql).as_deref() {
        Ok([one]) => Some(one.to_string()),
        _ => None,
    };
    let sql = parsed_buf.as_deref().unwrap_or(raw_sql);
    const KW: &[&str] = &[
        "WHERE",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "OUTER",
        "CROSS",
        "ON",
        "USING",
        "GROUP",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "HAVING",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "SELECT",
        "FROM",
        "SET",
        "VALUES",
    ];
    let mut ref_tables: Vec<String> = Vec::new();
    let mut aliases: BTreeMap<String, String> = BTreeMap::new();
    let bytes = sql.as_bytes();
    let (mut i, mut expect_tbl, mut last_tbl, mut saw_as) = (0, false, None::<String>, false);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i = skip_sql_string(bytes, i);
            (last_tbl, saw_as) = (None, false);
            continue;
        }
        if bytes[i] == b'"' {
            let start = i + 1;
            let end = bytes[start..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| start + p);
            let name = sql[start..end].to_owned();
            if expect_tbl {
                ref_tables.push(name.clone());
                (expect_tbl, last_tbl, saw_as) = (false, Some(name), false);
            } else if let Some(tbl) = last_tbl.take() {
                aliases.insert(name, tbl);
                saw_as = false;
            }
            i = (end + 1).min(bytes.len());
            continue;
        }
        if bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'.')) {
                i += 1;
            }
            let tok = &sql[start..i];
            let up = tok.to_ascii_uppercase();
            if expect_tbl {
                ref_tables.push(tok.to_owned());
                (expect_tbl, last_tbl, saw_as) = (false, Some(tok.to_owned()), false);
            } else if last_tbl.is_some() && up == "AS" {
                saw_as = true;
            } else if let Some(tbl) = last_tbl.take() {
                if saw_as || !KW.contains(&up.as_str()) {
                    aliases.insert(tok.to_owned(), tbl);
                } else {
                    expect_tbl = up == "FROM" || up == "JOIN";
                }
                saw_as = false;
            } else {
                expect_tbl = up == "FROM" || up == "JOIN";
            }
            continue;
        }
        if !bytes[i].is_ascii_whitespace() {
            (last_tbl, saw_as) = (None, false);
        }
        i += sql[i..].chars().next().unwrap().len_utf8();
    }
    let resolve_col = |tbl: Option<&str>,
                       col: &str,
                       memo: &mut BTreeMap<Name, Key>,
                       visiting: &mut BTreeSet<Name>,
                       roots: &mut BTreeMap<(String, String), usize>|
     -> Option<String> {
        if is_sys_col(col) {
            return None;
        }
        let candidates: Vec<&str> = match tbl {
            Some(t) => vec![t],
            None => ref_tables.iter().map(String::as_str).collect(),
        };
        for t in &candidates {
            if let Some(h) =
                resolve_table_col(t, col, graph, keep, memo, visiting, roots, &mut BTreeSet::new())
            {
                return Some(h);
            }
            if let Some(fg_logic::ir::Node::View { sql: vsql, .. }) =
                graph.nodes.get(&Name::View((*t).into()))
                && let Some(idx) = view_select_col_ord(vsql, col)
            {
                return Some(format!("vcol#{idx}"));
            }
        }
        None
    };

    let mut out = String::with_capacity(sql.len());
    let (mut i, mut expect_tbl, mut after_as, mut expect_alias) = (0, false, false, false);
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            if !out.ends_with(' ') && !out.is_empty() {
                out.push(' ');
            }
            i += 1;
            continue;
        }
        if bytes[i] == b'\'' {
            let start = i;
            i = skip_sql_string(bytes, i);
            out.push_str(&sql[start..i]);
            (after_as, expect_alias) = (false, false);
            continue;
        }
        if bytes[i] == b'"' {
            let start = i + 1;
            let end = bytes[start..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| start + p);
            let name = &sql[start..end];
            let next_i = (end + 1).min(bytes.len());
            if !expect_tbl && !after_as && bytes.get(next_i) == Some(&b'.') {
                let real_t = aliases
                    .get(name)
                    .map(String::as_str)
                    .or_else(|| ref_tables.iter().find(|rt| rt.as_str() == name).map(String::as_str));
                if let Some(rt) = real_t {
                    let c_start = next_i + 1;
                    let (col, adv) = if bytes.get(c_start) == Some(&b'"') {
                        let cs = c_start + 1;
                        let ce = bytes[cs..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| cs + p);
                        (&sql[cs..ce], (ce + 1).min(bytes.len()))
                    } else {
                        let mut ce = c_start;
                        while ce < bytes.len() && (bytes[ce].is_ascii_alphanumeric() || bytes[ce] == b'_') {
                            ce += 1;
                        }
                        (&sql[c_start..ce], ce)
                    };
                    let th = resolve_table_hash(rt, graph, keep, memo, visiting, roots);
                    let ch = resolve_col(Some(rt), col, memo, visiting, roots)
                        .unwrap_or_else(|| col.to_ascii_uppercase());
                    out.push_str(&th);
                    out.push('.');
                    out.push_str(&ch);
                    expect_alias = false;
                    i = adv;
                    continue;
                }
            }
            if expect_tbl {
                out.push_str(&resolve_table_hash(name, graph, keep, memo, visiting, roots));
                (expect_tbl, expect_alias) = (false, true);
            } else if after_as || (expect_alias && aliases.contains_key(name)) {
                out.push_str("__alias__");
                (after_as, expect_alias) = (false, false);
            } else if let Some(ch) = resolve_col(None, name, memo, visiting, roots) {
                out.push_str(&ch);
                expect_alias = false;
            } else {
                out.push('"');
                out.push_str(name);
                out.push('"');
                expect_alias = false;
            }
            i = next_i;
            continue;
        }
        if bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' {
            let start = i;
            while i < bytes.len()
                && (bytes[i].is_ascii_alphanumeric()
                    || bytes[i] == b'_'
                    || (bytes[i] == b'.' && bytes.get(i + 1) != Some(&b'"')))
            {
                i += 1;
            }
            let tok = &sql[start..i];
            let up = tok.to_ascii_uppercase();
            if !expect_tbl && !after_as && bytes.get(i) == Some(&b'.') && bytes.get(i + 1) == Some(&b'"') {
                let real_t = aliases
                    .get(tok)
                    .map(String::as_str)
                    .or_else(|| ref_tables.iter().find(|rt| rt.as_str() == tok).map(String::as_str));
                if let Some(rt) = real_t {
                    let cs = i + 2;
                    let ce = bytes[cs..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| cs + p);
                    let col = &sql[cs..ce];
                    let th = resolve_table_hash(rt, graph, keep, memo, visiting, roots);
                    let ch = resolve_col(Some(rt), col, memo, visiting, roots)
                        .unwrap_or_else(|| col.to_ascii_uppercase());
                    out.push_str(&th);
                    out.push('.');
                    out.push_str(&ch);
                    expect_alias = false;
                    i = (ce + 1).min(bytes.len());
                    continue;
                }
            }
            if expect_tbl {
                out.push_str(&resolve_table_hash(tok, graph, keep, memo, visiting, roots));
                (expect_tbl, expect_alias) = (false, true);
            } else if after_as || (expect_alias && up != "AS" && aliases.contains_key(tok)) {
                out.push_str("__alias__");
                (after_as, expect_alias) = (false, false);
            } else if let Some((t, c)) = tok.split_once('.') {
                let real_t = aliases
                    .get(t)
                    .map(String::as_str)
                    .or_else(|| ref_tables.iter().find(|rt| rt.as_str() == t).map(String::as_str));
                if let Some(rt) = real_t {
                    let th = resolve_table_hash(rt, graph, keep, memo, visiting, roots);
                    let ch = resolve_col(Some(rt), c, memo, visiting, roots)
                        .unwrap_or_else(|| c.to_ascii_uppercase());
                    out.push_str(&th);
                    out.push('.');
                    out.push_str(&ch);
                } else {
                    out.push_str(&up);
                }
                expect_alias = false;
            } else if let Some(ch) = resolve_col(None, tok, memo, visiting, roots) {
                out.push_str(&ch);
                expect_alias = false;
            } else {
                expect_tbl = up == "FROM" || up == "JOIN";
                after_as = up == "AS";
                if !after_as {
                    expect_alias = false;
                }
                out.push_str(&up);
            }
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        (after_as, expect_alias) = (false, false);
        i += ch.len_utf8();
    }
    out
}

pub(crate) fn sql_view_key_in_graph(
    sql: &str,
    params: &str,
    graph: &GraphSpec,
    ve_tables: &BTreeMap<String, crate::lower_hash::VeTableDef>,
) -> Key {
    use lance::deps::datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser};
    let parsed = match Parser::parse_sql(&GenericDialect {}, sql).as_deref() {
        Ok([one]) => one.to_string(),
        _ => sql.split_whitespace().collect::<Vec<_>>().join(" "),
    };
    let mut roots: BTreeMap<(String, String), usize> = ve_tables
        .iter()
        .flat_map(|(t, vt)| vt.root_cols.iter().map(move |(c, o)| ((t.clone(), c.clone()), *o)))
        .collect();
    for (t, vt) in ve_tables {
        if let Some(o) = vt.root_ord {
            roots.insert(("__root_tbl__".into(), t.clone()), o);
        }
    }
    let (mut memo, mut visiting, empty_keep) =
        (BTreeMap::new(), BTreeSet::new(), fg_logic::value_edge::KeepMap::default());
    let norm_sql = canonicalize_view_sql(&parsed, graph, &empty_keep, &mut memo, &mut visiting, &mut roots);
    let norm_params = if matches!(params.trim(), "" | "null" | "{}") { "{}" } else { params.trim() };
    Key::derive(fg_model::ids::Domain::Recipe, &[b"sql_view", norm_sql.as_bytes(), norm_params.as_bytes()])
}
