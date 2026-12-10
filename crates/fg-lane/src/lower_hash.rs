//! Structural, name-independent hashing for lowered `.tlane` nodes and ephemeral IDs.

use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
use fg_model::ids::{Domain, Key};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VeTableDef {
    pub source_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_ord: Option<usize>,
    pub root_cols: Vec<(String, usize)>,
    pub derived_edges: BTreeMap<String, Key>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_sql: Option<String>,
}

/// Deterministic short ID derived solely from an op's structural call signature (zero variable names).
pub(crate) fn structural_call_id(
    op: &OpSpec,
    constants: &Key,
    params: &BTreeMap<String, Param>,
    tag: &str,
    graph: &GraphSpec,
    owner_table: Option<&str>,
    roots: &mut BTreeMap<(String, String), usize>,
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
        hash_param(p, owner_table, graph, &mut memo, &mut visiting, roots, &mut buf);
        buf.push(b';');
    }
    let key = Key::derive(Domain::Edge, &[&buf]);
    format!("_e_{}", &key.to_string()[..10])
}

/// Deterministic short ID for an ephemeral SQL view (zero variable names).
pub(crate) fn structural_sql_id(
    sql: &str,
    params: &str,
    graph: &GraphSpec,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    let (mut memo, mut visiting) = (BTreeMap::new(), BTreeSet::new());
    let canon = crate::lower_sql::canonicalize_view_sql(sql, graph, &mut memo, &mut visiting, roots);
    let key = Key::derive(Domain::Edge, &[b"sql:", canon.as_bytes(), params.as_bytes()]);
    format!("_e_{}", &key.to_string()[..10])
}

/// Computes pure bottom-up structural `edge_hashes` for every derived node in `graph`.
/// Renaming any `.tlane` variable, table, column, ephemeral binding, or view never changes its hash.
pub(crate) fn compute_structural_edge_hashes(
    graph: &GraphSpec,
    roots: &mut BTreeMap<(String, String), usize>,
    out: &mut BTreeMap<String, Key>,
) {
    let (mut memo, mut visiting) = (BTreeMap::new(), BTreeSet::new());
    for (name, node) in &graph.nodes {
        let (Node::Column { .. } | Node::Rows { .. } | Node::Value { .. } | Node::View { .. }) = node else {
            continue;
        };
        let node_name = match name {
            Name::Column { table, column } => format!("{table}.{column}"),
            Name::Rows(t) | Name::Value(t) | Name::View(t) => t.clone(),
            _ => continue,
        };
        out.insert(node_name, hash_node(name, graph, &mut memo, &mut visiting, roots));
    }
}

/// Builds the `.tlane`-resolved `VeTableDef` map (`source_id`, root ordinals, derived `col -> edge_hash`).
pub(crate) fn populate_ve_tables(
    graph: &GraphSpec,
    tables: &[crate::plan::TableInit],
    roots: &BTreeMap<(String, String), usize>,
    edge_hashes: &BTreeMap<String, Key>,
    out: &mut BTreeMap<String, crate::plan::VeTableDef>,
) {
    for t in tables {
        let mut rcols: Vec<(String, usize)> = roots
            .iter()
            .filter(|((tbl, _), _)| tbl == &t.name)
            .map(|((_, col), &ord)| (col.clone(), ord))
            .collect();
        rcols.sort_by_key(|(_, ord)| *ord);
        out.entry(t.name.clone()).or_insert_with(|| crate::plan::VeTableDef {
            source_id: t.name.clone(),
            root_ord: roots.get(&("__root_tbl__".to_owned(), t.name.clone())).copied(),
            root_cols: rcols,
            derived_edges: BTreeMap::new(),
            view_sql: None,
        });
    }
    for (name, node) in &graph.nodes {
        match (name, node) {
            (Name::Column { table, column }, Node::Column { .. }) => {
                let entry = out.entry(table.clone()).or_insert_with(|| crate::plan::VeTableDef {
                    source_id: table.clone(),
                    ..Default::default()
                });
                if let Some(&eh) = edge_hashes.get(&format!("{table}.{column}")) {
                    entry.derived_edges.insert(column.clone(), eh);
                }
            }
            (Name::View(v), Node::View { sql, .. }) => {
                let entry = out.entry(v.clone()).or_insert_with(|| crate::plan::VeTableDef {
                    source_id: v.clone(),
                    ..Default::default()
                });
                entry.view_sql = Some(sql.clone());
            }
            _ => {}
        }
    }
}

pub(crate) fn root_ord(roots: &mut BTreeMap<(String, String), usize>, table: &str, col: &str) -> usize {
    let key = (table.to_owned(), col.to_owned());
    if let Some(&ord) = roots.get(&key) {
        return ord;
    }
    let ord = roots.keys().filter(|(t, _)| t == table).count();
    roots.insert(key, ord);
    ord
}

pub(crate) fn resolve_table_col(
    table: &str,
    col: &str,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
    seen: &mut BTreeSet<String>,
) -> Option<String> {
    if !seen.insert(table.to_owned()) {
        return None;
    }
    let n = Name::Column { table: table.into(), column: col.into() };
    if graph.nodes.contains_key(&n) {
        return Some(hash_node(&n, graph, memo, visiting, roots).to_string());
    }
    if let Some(&ord) = roots.get(&(table.to_owned(), col.to_owned())) {
        return Some(format!("root#{ord}"));
    }
    let sources: Vec<String> = graph
        .nodes
        .keys()
        .filter_map(|k| match k {
            Name::Writer { table: t, source } if t == table => Some(source.clone()),
            _ => None,
        })
        .collect();
    if sources.len() == 1 {
        return resolve_table_col(&sources[0], col, graph, memo, visiting, roots, seen);
    }
    if sources.len() > 1 {
        let mut parts: Vec<String> = sources
            .iter()
            .filter_map(|s| resolve_table_col(s, col, graph, memo, visiting, roots, &mut seen.clone()))
            .collect();
        if !parts.is_empty() {
            parts.sort();
            return Some(Key::derive(Domain::Edge, &[b"ucol:", parts.join(",").as_bytes()]).to_string());
        }
    }
    None
}

pub(crate) fn hash_table_ref(
    tbl: &str,
    graph: &GraphSpec,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    if let Some(n) =
        [Name::Rows(tbl.into()), Name::View(tbl.into())].into_iter().find(|n| graph.nodes.contains_key(n))
    {
        return hash_node(&n, graph, memo, visiting, roots).to_string();
    }
    let writers: Vec<Name> = graph
        .nodes
        .keys()
        .filter(|n| matches!(n, Name::Writer { table, .. } if table == tbl))
        .cloned()
        .collect();
    if !writers.is_empty() {
        let mut hs: Vec<String> =
            writers.iter().map(|w| hash_node(w, graph, memo, visiting, roots).to_string()).collect();
        hs.sort();
        return if hs.len() == 1 {
            hs.pop().unwrap()
        } else {
            Key::derive(Domain::Edge, &[b"union:", hs.join(",").as_bytes()]).to_string()
        };
    }
    let ord = root_ord(roots, "__root_tbl__", tbl);
    format!("__root#{ord}__")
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
            let resolved = owner_table.and_then(|t| {
                resolve_table_col(t, column, graph, memo, visiting, roots, &mut BTreeSet::new())
            });
            if let Some(h) = resolved {
                buf.extend(h.as_bytes());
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
            let all_cols = !ps.is_empty() && ps.values().all(|v| matches!(v, Param::Column { .. }));
            if all_cols {
                let mut entries: Vec<Vec<u8>> = ps
                    .values()
                    .map(|x| {
                        let mut eb = Vec::new();
                        hash_param(x, owner_table, graph, memo, visiting, roots, &mut eb);
                        eb
                    })
                    .collect();
                entries.sort();
                for eb in entries {
                    buf.extend(eb);
                    buf.push(b',');
                }
            } else {
                for (k, x) in ps {
                    buf.extend(k.as_bytes());
                    buf.push(b':');
                    hash_param(x, owner_table, graph, memo, visiting, roots, buf);
                    buf.push(b',');
                }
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
        Some(Node::Writer { column, .. }) => {
            buf.extend(b"writer:");
            if let Name::Writer { source, .. } = name {
                buf.extend(hash_table_ref(source, graph, memo, visiting, roots).as_bytes());
                if let Some(col) = column {
                    buf.push(b'.');
                    let ch =
                        resolve_table_col(source, col, graph, memo, visiting, roots, &mut BTreeSet::new())
                            .unwrap_or_else(|| format!("root#{}", root_ord(roots, source, col)));
                    buf.extend(ch.as_bytes());
                }
            }
        }
        None => buf.extend(b"missing"),
    }
    visiting.remove(name);
    let key = Key::derive(Domain::Edge, &[&buf]);
    memo.insert(name.clone(), key);
    key
}
