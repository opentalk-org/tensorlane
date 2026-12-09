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
    let mut buf = Vec::new();
    buf.extend(tag.as_bytes());
    buf.push(b':');
    buf.extend(op.op_key.0);
    buf.extend(constants.0);
    for (k, p) in params {
        buf.extend(k.as_bytes());
        buf.push(b'=');
        hash_param(p, owner_table, graph, &mut memo, &mut visiting, &mut buf);
        buf.push(b';');
    }
    let key = Key::derive(Domain::Edge, &[&buf]);
    format!("_e_{}", &key.to_string()[..10])
}

/// Computes pure bottom-up structural `edge_hashes` for every derived node in `graph`.
/// Renaming any `.tlane` variable, table, column, ephemeral binding, or view never changes its hash.
pub(crate) fn compute_structural_edge_hashes(graph: &GraphSpec, out: &mut BTreeMap<String, Key>) {
    let mut memo: BTreeMap<Name, Key> = BTreeMap::new();
    let mut visiting: BTreeSet<Name> = BTreeSet::new();
    for (name, node) in &graph.nodes {
        let (Node::Column { .. } | Node::Rows { .. } | Node::Value { .. } | Node::View { .. }) = node else {
            continue;
        };
        let node_name = match name {
            Name::Column { table, column } => format!("{table}.{column}"),
            Name::Rows(t) | Name::Value(t) | Name::View(t) => t.clone(),
            _ => continue,
        };
        out.insert(node_name, hash_node(name, graph, &mut memo, &mut visiting));
    }
}

fn hash_param(
    p: &Param,
    owner_table: Option<&str>,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    buf: &mut Vec<u8>,
) {
    match p {
        Param::Column { column, fields } => {
            buf.extend(b"col:");
            let up = owner_table
                .map(|t| Name::Column { table: t.into(), column: column.clone() })
                .filter(|n| graph.nodes.contains_key(n));
            if let Some(n) = up {
                buf.extend(hash_node(&n, graph, memo, visiting).0);
            } else {
                buf.extend(b"root");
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
                buf.extend(hash_node(&n, graph, memo, visiting).0);
            } else {
                buf.extend(b"root");
            }
            for f in fields {
                buf.push(b'.');
                buf.extend(f.as_bytes());
            }
        }
        Param::List(ps) => {
            buf.extend(b"list[");
            for x in ps {
                hash_param(x, owner_table, graph, memo, visiting, buf);
                buf.push(b',');
            }
            buf.push(b']');
        }
        Param::Map(ps) => {
            buf.extend(b"map{");
            for (k, x) in ps {
                buf.extend(k.as_bytes());
                buf.push(b':');
                hash_param(x, owner_table, graph, memo, visiting, buf);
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
                buf.extend(hash_node(&n, graph, memo, visiting).0);
            } else {
                buf.extend(b"root");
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
                buf.extend(hash_node(&n, graph, memo, visiting).0);
            } else {
                buf.extend(b"root");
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

/// Canonicalizes SQL view text by replacing table names after `FROM`/`JOIN` with upstream structural hashes
/// (or `"__root__"`) so renaming an upstream table or view never changes the view's structural hash.
fn canonicalize_view_sql(
    sql: &str,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut expect_tbl = false;
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            if !out.ends_with(' ') && !out.is_empty() {
                out.push(' ');
            }
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            let start = i + 1;
            let end = bytes[start..].iter().position(|&b| b == b'"').map_or(bytes.len(), |p| start + p);
            let name = &sql[start..end];
            if expect_tbl {
                let up = [Name::Rows(name.into()), Name::View(name.into())]
                    .into_iter()
                    .find(|n| graph.nodes.contains_key(n));
                match up {
                    Some(n) => out.push_str(&hash_node(&n, graph, memo, visiting).to_string()),
                    None => out.push_str("__root__"),
                }
                expect_tbl = false;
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
                let up = [Name::Rows(tok.into()), Name::View(tok.into())]
                    .into_iter()
                    .find(|n| graph.nodes.contains_key(n));
                match up {
                    Some(n) => out.push_str(&hash_node(&n, graph, memo, visiting).to_string()),
                    None => out.push_str("__root__"),
                }
                expect_tbl = false;
            } else {
                let up = tok.to_ascii_uppercase();
                expect_tbl = up == "FROM" || up == "JOIN";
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
                hash_param(p, owner, graph, memo, visiting, &mut buf);
                buf.push(b';');
            }
        }
        Some(Node::View { sql, params }) => {
            buf.extend(b"view:");
            buf.extend(canonicalize_view_sql(sql, graph, memo, visiting).as_bytes());
            buf.extend(params.as_bytes());
        }
        _ => buf.extend(b"other"),
    }
    visiting.remove(name);
    let key = Key::derive(Domain::Edge, &[&buf]);
    memo.insert(name.clone(), key);
    key
}
