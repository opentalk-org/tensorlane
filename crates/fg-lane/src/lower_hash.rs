//! Structural, name-independent hashing for lowered `.tlane` nodes, ephemeral IDs, and SQL views.

use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
use fg_model::ids::{Domain, Key};
use std::collections::{BTreeMap, BTreeSet};

/// Deterministic short ID derived solely from an op's structural call signature (zero variable names).
pub(crate) fn structural_call_id(
    op: &OpSpec,
    constants: &Key,
    params: &BTreeMap<String, Param>,
    tag: &str,
    graph: &GraphSpec,
    owner_table: Option<&str>,
) -> String {
    let mut memo = BTreeMap::new();
    let mut visiting = BTreeSet::new();
    let mut roots = BTreeMap::new();
    let mut buf = Vec::new();
    buf.extend(tag.as_bytes());
    buf.push(b':');
    buf.extend(op.op_key.0);
    buf.extend(constants.0);
    for (k, p) in params {
        buf.extend(k.as_bytes());
        buf.push(b'=');
        hash_param(p, owner_table, graph, &mut memo, &mut visiting, &mut roots, &mut buf);
        buf.push(b';');
    }
    let key = Key::derive(Domain::Edge, &[&buf]);
    format!("_e_{}", &key.to_string()[..10])
}

/// Computes pure bottom-up structural `edge_hashes` for every derived node in `graph`.
/// Renaming any `.tlane` variable, table, column, ephemeral binding, or view never changes its hash.
pub(crate) fn compute_structural_edge_hashes(graph: &GraphSpec, out: &mut BTreeMap<String, Key>) {
    let (mut memo, mut visiting, mut roots) = (BTreeMap::new(), BTreeSet::new(), BTreeMap::new());
    for (name, node) in &graph.nodes {
        let (Node::Column { .. } | Node::Rows { .. } | Node::Value { .. } | Node::View { .. }) = node else {
            continue;
        };
        let node_name = match name {
            Name::Column { table, column } => format!("{table}.{column}"),
            Name::Rows(t) | Name::Value(t) | Name::View(t) => t.clone(),
            _ => continue,
        };
        out.insert(node_name, hash_node(name, graph, &mut memo, &mut visiting, &mut roots));
    }
}

fn root_ord(roots: &mut BTreeMap<(String, String), usize>, table: &str, col: &str) -> usize {
    let key = (table.to_owned(), col.to_owned());
    if let Some(&ord) = roots.get(&key) {
        return ord;
    }
    let ord = roots.keys().filter(|(t, _)| t == table).count();
    roots.insert(key, ord);
    ord
}

fn hash_param(
    p: &Param,
    owner_table: Option<&str>,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
    buf: &mut Vec<u8>,
) {
    match p {
        Param::Column { column, fields } => {
            buf.extend(b"col:");
            let up = owner_table
                .map(|t| Name::Column { table: t.into(), column: column.clone() })
                .filter(|n| graph.nodes.contains_key(n));
            if let Some(n) = up {
                buf.extend(hash_node(&n, graph, memo, visiting, roots).0);
            } else {
                let ord = root_ord(roots, owner_table.unwrap_or(""), column);
                buf.extend(format!("root#{ord}").as_bytes());
            }
            for f in fields {
                buf.push(b'.');
                buf.extend(f.as_bytes());
            }
        }
        Param::Value { value, fields } => {
            buf.extend(b"val:");
            let n = Name::Value(value.clone());
            if graph.nodes.contains_key(&n) {
                buf.extend(hash_node(&n, graph, memo, visiting, roots).0);
            } else {
                let ord = root_ord(roots, "__val__", value);
                buf.extend(format!("root#{ord}").as_bytes());
            }
            for f in fields {
                buf.push(b'.');
                buf.extend(f.as_bytes());
            }
        }
        Param::List(ps) => {
            buf.extend(b"list[");
            for x in ps {
                hash_param(x, owner_table, graph, memo, visiting, roots, buf);
                buf.push(b',');
            }
            buf.push(b']');
        }
        Param::Map(ps) => {
            buf.extend(b"map{");
            for (k, x) in ps {
                buf.extend(k.as_bytes());
                buf.push(b':');
                hash_param(x, owner_table, graph, memo, visiting, roots, buf);
                buf.push(b',');
            }
            buf.push(b'}');
        }
        Param::Constant { hash, .. } => {
            buf.extend(b"const:");
            buf.extend(hash.0);
        }
        Param::Stream { table, column, fields } => {
            buf.extend(b"stream:");
            let up = column
                .as_ref()
                .map(|c| Name::Column { table: table.clone(), column: c.clone() })
                .filter(|n| graph.nodes.contains_key(n))
                .or_else(|| {
                    [Name::Rows(table.clone()), Name::View(table.clone())]
                        .into_iter()
                        .find(|n| graph.nodes.contains_key(n))
                });
            if let Some(n) = up {
                buf.extend(hash_node(&n, graph, memo, visiting, roots).0);
            } else {
                let ord = root_ord(roots, table, column.as_deref().unwrap_or("*"));
                buf.extend(format!("root#{ord}").as_bytes());
            }
            for f in fields {
                buf.push(b'.');
                buf.extend(f.as_bytes());
            }
        }
        Param::Result { table, fields } => {
            buf.extend(b"res:");
            let up = [Name::Rows(table.clone()), Name::View(table.clone()), Name::Value(table.clone())]
                .into_iter()
                .find(|n| graph.nodes.contains_key(n));
            if let Some(n) = up {
                buf.extend(hash_node(&n, graph, memo, visiting, roots).0);
            } else {
                let ord = root_ord(roots, table, "*");
                buf.extend(format!("root#{ord}").as_bytes());
            }
            for f in fields {
                buf.push(b'.');
                buf.extend(f.as_bytes());
            }
        }
        Param::Secret(s) => {
            buf.extend(b"secret:");
            buf.extend(s.as_bytes());
        }
    }
}

fn resolve_table_hash(
    name: &str,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    let up = [Name::Rows(name.into()), Name::View(name.into())]
        .into_iter()
        .find(|n| graph.nodes.contains_key(n))
        .or_else(|| {
            graph.nodes.keys().find(|n| matches!(n, Name::Writer { table, .. } if table == name)).cloned()
        });
    match up {
        Some(n) => hash_node(&n, graph, memo, visiting, roots).to_string(),
        None => "__root__".into(),
    }
}

/// Canonicalizes SQL view text by replacing table names, qualified `tbl.col`, and derived column
/// references with structural hashes (while skipping SQL string literals verbatim).
fn canonicalize_view_sql(
    sql: &str,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    // Pass 1: collect referenced table names after FROM/JOIN (skipping single-quoted strings).
    let mut ref_tables: Vec<String> = Vec::new();
    let bytes = sql.as_bytes();
    let (mut i, mut expect_tbl) = (0, false);
    while i < bytes.len() {
        if bytes[i] == b'\'' {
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
            continue;
        }
        if bytes[i] == b'"' {
            let start = i + 1;
            let end = bytes[start..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| start + p);
            if expect_tbl {
                ref_tables.push(sql[start..end].to_owned());
                expect_tbl = false;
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
            if expect_tbl {
                ref_tables.push(tok.to_owned());
                expect_tbl = false;
            } else {
                let up = tok.to_ascii_uppercase();
                expect_tbl = up == "FROM" || up == "JOIN";
            }
            continue;
        }
        i += sql[i..].chars().next().unwrap().len_utf8();
    }
    let resolve_col = |tbl: Option<&str>,
                       col: &str,
                       memo: &mut BTreeMap<Name, Key>,
                       visiting: &mut BTreeSet<Name>,
                       roots: &mut BTreeMap<(String, String), usize>|
     -> Option<String> {
        let candidates: Vec<&str> = match tbl {
            Some(t) => vec![t],
            None => ref_tables.iter().map(String::as_str).collect(),
        };
        for t in candidates {
            let n = Name::Column { table: t.into(), column: col.into() };
            if graph.nodes.contains_key(&n) {
                return Some(hash_node(&n, graph, memo, visiting, roots).to_string());
            }
        }
        None
    };

    // Pass 2: emit canonicalized SQL.
    let mut out = String::with_capacity(sql.len());
    let (mut i, mut expect_tbl, mut after_as) = (0, false, false);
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
            out.push_str(&sql[start..i]);
            after_as = false;
            continue;
        }
        if bytes[i] == b'"' {
            let start = i + 1;
            let end = bytes[start..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| start + p);
            let name = &sql[start..end];
            if expect_tbl {
                out.push_str(&resolve_table_hash(name, graph, memo, visiting, roots));
                expect_tbl = false;
            } else if after_as {
                out.push_str("__alias__");
                after_as = false;
            } else if let Some(ch) = resolve_col(None, name, memo, visiting, roots) {
                out.push_str(&ch);
            } else {
                out.push('"');
                out.push_str(name);
                out.push('"');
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
            if expect_tbl {
                out.push_str(&resolve_table_hash(tok, graph, memo, visiting, roots));
                expect_tbl = false;
            } else if after_as {
                out.push_str("__alias__");
                after_as = false;
            } else if let Some((t, c)) = tok.split_once('.') {
                if ref_tables.iter().any(|rt| rt == t) {
                    let th = resolve_table_hash(t, graph, memo, visiting, roots);
                    let ch = resolve_col(Some(t), c, memo, visiting, roots)
                        .unwrap_or_else(|| c.to_ascii_uppercase());
                    out.push_str(&th);
                    out.push('.');
                    out.push_str(&ch);
                } else {
                    out.push_str(&tok.to_ascii_uppercase());
                }
            } else if let Some(ch) = resolve_col(None, tok, memo, visiting, roots) {
                out.push_str(&ch);
            } else {
                let up = tok.to_ascii_uppercase();
                expect_tbl = up == "FROM" || up == "JOIN";
                after_as = up == "AS";
                out.push_str(&up);
            }
            continue;
        }
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn hash_node(
    name: &Name,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> Key {
    if let Some(&k) = memo.get(name) {
        return k;
    }
    if !visiting.insert(name.clone()) {
        return Key::derive(Domain::Edge, &[b"cycle"]);
    }
    let owner = match name {
        Name::Column { table, .. } | Name::Writer { table, .. } => Some(table.as_str()),
        Name::Rows(t) | Name::View(t) => Some(t.as_str()),
        _ => None,
    };
    let mut buf = Vec::new();
    match graph.nodes.get(name) {
        Some(
            Node::Column { op, params, constants, .. }
            | Node::Rows { op, params, constants, .. }
            | Node::Value { op, params, constants }
            | Node::Actor { op, params, constants },
        ) => {
            buf.extend(op.op_key.0);
            buf.extend(constants.0);
            for (k, p) in params {
                buf.extend(k.as_bytes());
                buf.push(b'=');
                hash_param(p, owner, graph, memo, visiting, roots, &mut buf);
                buf.push(b';');
            }
        }
        Some(Node::View { sql, params }) => {
            buf.extend(b"view:");
            buf.extend(canonicalize_view_sql(sql, graph, memo, visiting, roots).as_bytes());
            buf.extend(params.as_bytes());
        }
        _ => buf.extend(b"other"),
    }
    visiting.remove(name);
    let key = Key::derive(Domain::Edge, &[&buf]);
    memo.insert(name.clone(), key);
    key
}
