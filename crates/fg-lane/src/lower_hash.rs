//! Structural, name-independent hashing for lowered `.tlane` nodes and ephemeral IDs.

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

pub(crate) fn hash_node(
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
            buf.extend(crate::lower_sql::canonicalize_view_sql(sql, graph, memo, visiting, roots).as_bytes());
            buf.extend(params.as_bytes());
        }
        _ => buf.extend(b"other"),
    }
    visiting.remove(name);
    let key = Key::derive(Domain::Edge, &[&buf]);
    memo.insert(name.clone(), key);
    key
}
