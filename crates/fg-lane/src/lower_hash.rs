//! Structural, name-independent hashing for lowered `.tlane` nodes and ephemeral IDs.
use fg_logic::ir::{GraphSpec, Name, Node, OpSpec, Param};
use fg_logic::value_edge::KeepMap;
pub use fg_model::edge::VeTableDef;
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
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    let (mut memo, mut visiting, mut buf) = (BTreeMap::new(), BTreeSet::new(), Vec::new());
    buf.extend(tag.as_bytes());
    buf.push(b':');
    buf.extend(op.op_key.0);
    buf.extend(constants.0);
    let empty_keep = KeepMap::default();
    for (k, p) in params {
        buf.extend(k.as_bytes());
        buf.push(b'=');
        hash_param(p, owner_table, graph, &empty_keep, &mut memo, &mut visiting, roots, &mut buf);
        buf.push(b';');
    }
    format!("_e_{}", &Key::derive(Domain::Edge, &[&buf]).to_string()[..10])
}
pub(crate) fn structural_sql_id(
    sql: &str,
    params: &str,
    graph: &GraphSpec,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    let (mut memo, mut visiting) = (BTreeMap::new(), BTreeSet::new());
    let canon = crate::lower_sql::canonicalize_view_sql(
        sql,
        graph,
        &KeepMap::default(),
        &mut memo,
        &mut visiting,
        roots,
    );
    let key = Key::derive(Domain::Edge, &[b"sql:", canon.as_bytes(), params.as_bytes()]);
    format!("_e_{}", &key.to_string()[..10])
}

/// Computes pure bottom-up structural `edge_hashes` for every derived node in `graph`.
/// Renaming any `.tlane` variable, table, column, ephemeral binding, or view never changes its hash.
pub(crate) fn compute_structural_edge_hashes(
    graph: &GraphSpec,
    keep: &KeepMap,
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
        out.insert(node_name, hash_node(name, graph, keep, &mut memo, &mut visiting, roots));
    }
}

/// Builds the `.tlane`-resolved `VeTableDef` map (`source_id`, root ordinals, derived `col -> edge_hash`).
pub(crate) fn populate_ve_tables(
    graph: &GraphSpec,
    tables: &[crate::plan::TableInit],
    seeds: &BTreeMap<String, crate::tvar::TableSeed>,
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
        let rord = roots.get(&("__root_tbl__".to_owned(), t.name.clone())).copied();
        let source_id = match seeds.get(&t.name) {
            Some(crate::tvar::TableSeed::Store(ptr)) => ptr.clone(),
            _ => rord.map_or_else(|| t.name.clone(), |o| format!("root#{o}")),
        };
        out.entry(t.name.clone()).or_insert_with(|| crate::plan::VeTableDef {
            source_id,
            root_ord: rord,
            root_cols: rcols,
            derived_edges: BTreeMap::new(),
            view_sql: None,
        });
    }
    for (name, node) in &graph.nodes {
        match (name, node) {
            (Name::Column { table, column }, Node::Column { .. }) => {
                let e = out.entry(table.clone()).or_insert_with(|| crate::plan::VeTableDef {
                    source_id: table.clone(),
                    ..Default::default()
                });
                if let Some(&eh) = edge_hashes.get(&format!("{table}.{column}")) {
                    e.derived_edges.insert(column.clone(), eh);
                }
            }
            (Name::Rows(t), Node::Rows { .. }) | (Name::Writer { table: t, .. }, Node::Writer { .. }) => {
                out.entry(t.clone()).or_insert_with(|| crate::plan::VeTableDef {
                    source_id: t.clone(),
                    ..Default::default()
                });
            }
            (Name::View(v), Node::View { sql, .. }) => {
                out.entry(v.clone())
                    .or_insert_with(|| crate::plan::VeTableDef { source_id: v.clone(), ..Default::default() })
                    .view_sql = Some(sql.clone());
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_table_col(
    table: &str,
    col: &str,
    graph: &GraphSpec,
    keep: &KeepMap,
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
        return Some(hash_node(&n, graph, keep, memo, visiting, roots).to_string());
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
        return resolve_table_col(&sources[0], col, graph, keep, memo, visiting, roots, seen);
    }
    if sources.len() > 1 {
        let mut parts: Vec<String> = sources
            .iter()
            .filter_map(|s| resolve_table_col(s, col, graph, keep, memo, visiting, roots, &mut seen.clone()))
            .collect();
        if !parts.is_empty() {
            parts.sort();
            parts.dedup();
            return Some(Key::derive(Domain::Edge, &[b"ucol:", parts.join(",").as_bytes()]).to_string());
        }
    }
    None
}

pub(crate) fn hash_table_ref(
    tbl: &str,
    graph: &GraphSpec,
    keep: &KeepMap,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
) -> String {
    if let Some(n) =
        [Name::Rows(tbl.into()), Name::View(tbl.into())].into_iter().find(|n| graph.nodes.contains_key(n))
    {
        return hash_node(&n, graph, keep, memo, visiting, roots).to_string();
    }
    let writers: Vec<Name> = graph
        .nodes
        .keys()
        .filter(|n| matches!(n, Name::Writer { table, .. } if table == tbl))
        .cloned()
        .collect();
    if !writers.is_empty() {
        let mut hs: Vec<String> =
            writers.iter().map(|w| hash_node(w, graph, keep, memo, visiting, roots).to_string()).collect();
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

#[allow(clippy::too_many_arguments)]
fn hash_param(
    p: &Param,
    owner_table: Option<&str>,
    graph: &GraphSpec,
    keep: &KeepMap,
    memo: &mut BTreeMap<Name, Key>,
    visiting: &mut BTreeSet<Name>,
    roots: &mut BTreeMap<(String, String), usize>,
    buf: &mut Vec<u8>,
) {
    match p {
        Param::Column { column, fields } => {
            buf.extend(b"col:");
            let resolved = owner_table.and_then(|t| {
                resolve_table_col(t, column, graph, keep, memo, visiting, roots, &mut BTreeSet::new())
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
                buf.extend(hash_node(&n, graph, keep, memo, visiting, roots).0);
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
            ps.iter().for_each(|x| {
                hash_param(x, owner_table, graph, keep, memo, visiting, roots, buf);
                buf.push(b',');
            });
            buf.push(b']');
        }
        Param::Map(ps) => {
            buf.extend(b"map{");
            if !ps.is_empty() && ps.values().all(|v| matches!(v, Param::Column { .. })) {
                let mut es: Vec<Vec<u8>> = ps
                    .values()
                    .map(|x| {
                        let mut eb = Vec::new();
                        hash_param(x, owner_table, graph, keep, memo, visiting, roots, &mut eb);
                        eb
                    })
                    .collect();
                es.sort();
                es.iter().for_each(|eb| (buf.extend(eb), buf.push(b',')).1);
            } else {
                for (k, x) in ps {
                    buf.extend(k.as_bytes());
                    buf.push(b':');
                    hash_param(x, owner_table, graph, keep, memo, visiting, roots, buf);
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
                buf.extend(hash_node(&n, graph, keep, memo, visiting, roots).0);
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
                buf.extend(hash_node(&n, graph, keep, memo, visiting, roots).0);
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
    keep: &KeepMap,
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
            buf.extend(keep.canon_fn(op.op_key).0);
            buf.extend(constants.0);
            for (k, p) in params {
                buf.extend(k.as_bytes());
                buf.push(b'=');
                hash_param(p, owner, graph, keep, memo, visiting, roots, &mut buf);
                buf.push(b';');
            }
        }
        Some(Node::View { sql, params }) => {
            buf.extend(b"view:");
            buf.extend(
                crate::lower_sql::canonicalize_view_sql(sql, graph, keep, memo, visiting, roots).as_bytes(),
            );
            buf.extend(params.as_bytes());
        }
        Some(Node::Writer { column, .. }) => {
            buf.extend(b"writer:");
            if let Name::Writer { source, .. } = name {
                buf.extend(hash_table_ref(source, graph, keep, memo, visiting, roots).as_bytes());
                if let Some(col) = column {
                    buf.push(b'.');
                    let mut s = BTreeSet::new();
                    let ch = resolve_table_col(source, col, graph, keep, memo, visiting, roots, &mut s)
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
