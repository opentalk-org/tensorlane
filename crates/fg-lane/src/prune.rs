//! Single-source-of-truth graph pruning for both runtime execution and pruned run-history emission.

use crate::lower_hash::{compute_structural_edge_hashes, populate_ve_tables, root_ord};
use crate::plan::Lowered;
use fg_logic::ir::{GraphSpec, Name, Node, Param, Target};
use fg_logic::value_edge::KeepMap;
use fg_model::rpc::Slice;
use std::collections::{BTreeMap, BTreeSet};

/// Result of pruning a [`Lowered`] graph to a target set and optional refresh slices.
#[derive(Clone, Debug)]
pub struct PrunedGraph {
    pub lowered: Lowered,
    pub reach_nodes: BTreeSet<Name>,
    pub reach_ops: BTreeSet<String>,
    pub reach_tables: BTreeSet<String>,
}

fn node_op_name(node: &Node) -> Option<&str> {
    match node {
        Node::Column { op, .. } | Node::Rows { op, .. } | Node::Value { op, .. } | Node::Actor { op, .. } => {
            Some(&op.name)
        }
        Node::Writer { .. } | Node::View { .. } => None,
    }
}

/// Prunes `lowered` to only the nodes, tables, seeds, and ops reachable from `targets` (or
/// `lowered.graph.targets` when `None`) plus any views referenced by `slices`, and recomputes
/// structural `edge_hashes` and `ve_tables` on the pruned graph.
pub fn prune_graph_to_targets(
    lowered: &Lowered,
    targets: Option<&BTreeSet<Target>>,
    slices: &[Slice],
) -> PrunedGraph {
    let mut graph = lowered.graph.clone();
    if let Some(ts) = targets {
        graph.targets = ts.clone();
    }
    let (mut by_table, mut all_tables) = (BTreeMap::<String, Vec<Name>>::new(), BTreeSet::new());
    for n in graph.nodes.keys() {
        if let Some(t) = n.table() {
            all_tables.insert(t.to_owned());
            by_table.entry(t.to_owned()).or_default().push(n.clone());
        }
    }
    all_tables.extend(lowered.tables.iter().map(|t| t.name.clone()));

    let (keep, keep_tbls) = if graph.targets.is_empty() {
        (graph.nodes.keys().cloned().collect::<BTreeSet<_>>(), all_tables)
    } else {
        walk_reachable(&graph, &by_table, &all_tables, slices)
    };

    graph.nodes.retain(|n, _| keep.contains(n));
    graph.groups.retain(|_, ms| {
        ms.retain(|n| keep.contains(n));
        !ms.is_empty()
    });

    let mut out = lowered.clone();
    out.tables.retain(|t| keep_tbls.contains(&t.name));
    out.seeds.retain(|t, _| keep_tbls.contains(t));
    out.table_options.retain(|t, _| keep_tbls.contains(t));
    recompute_pruned_hashes(&mut graph, &mut out);
    out.graph = graph;

    let reach_ops = out.graph.nodes.values().filter_map(|n| node_op_name(n).map(str::to_owned)).collect();
    PrunedGraph { lowered: out, reach_nodes: keep, reach_ops, reach_tables: keep_tbls }
}

fn walk_reachable(
    graph: &GraphSpec,
    by_table: &BTreeMap<String, Vec<Name>>,
    all_tables: &BTreeSet<String>,
    slices: &[Slice],
) -> (BTreeSet<Name>, BTreeSet<String>) {
    let (mut keep, mut keep_tbls, mut stack) = (BTreeSet::new(), BTreeSet::new(), Vec::new());
    let touch = |t: &str, kt: &mut BTreeSet<String>, st: &mut Vec<Name>| {
        kt.insert(t.to_owned());
        if let Some(ns) = by_table.get(t) {
            st.extend(ns.iter().cloned());
        }
    };
    for tgt in &graph.targets {
        match tgt {
            Target::Table(t) => touch(t, &mut keep_tbls, &mut stack),
            Target::Column { table, column } => {
                keep_tbls.insert(table.clone());
                stack.push(Name::Column { table: table.clone(), column: column.clone() });
            }
            Target::Value(v) => stack.push(Name::Value(v.clone())),
            Target::Writer { table, source } => {
                keep_tbls.extend([table.clone(), source.clone()]);
                stack.push(Name::Writer { table: table.clone(), source: source.clone() });
            }
        }
    }
    if !slices.is_empty() {
        for n in graph.nodes.keys() {
            if let Name::View(v) = n
                && slices.iter().any(|s| s.sql.contains(v.as_str()))
            {
                touch(v, &mut keep_tbls, &mut stack);
                stack.push(n.clone());
            }
        }
    }
    drain_stack(graph, by_table, all_tables, &mut keep, &mut keep_tbls, &mut stack);

    // Keep Name::Actor nodes whose actor name or op name is referenced by any reachable node.
    let ops_so_far: BTreeSet<&str> =
        keep.iter().filter_map(|n| graph.nodes.get(n).and_then(node_op_name)).collect();
    let mut actor_seed = Vec::new();
    for (n, node) in &graph.nodes {
        if let Name::Actor(an) = n
            && !keep.contains(n)
            && (ops_so_far.contains(an.as_str())
                || node_op_name(node).is_some_and(|op| ops_so_far.contains(op)))
        {
            actor_seed.push(n.clone());
        }
    }
    if !actor_seed.is_empty() {
        stack.extend(actor_seed);
        drain_stack(graph, by_table, all_tables, &mut keep, &mut keep_tbls, &mut stack);
    }
    (keep, keep_tbls)
}

fn drain_stack(
    graph: &GraphSpec,
    by_table: &BTreeMap<String, Vec<Name>>,
    all_tables: &BTreeSet<String>,
    keep: &mut BTreeSet<Name>,
    keep_tbls: &mut BTreeSet<String>,
    stack: &mut Vec<Name>,
) {
    let touch = |t: &str, kt: &mut BTreeSet<String>, st: &mut Vec<Name>| {
        kt.insert(t.to_owned());
        if let Some(ns) = by_table.get(t) {
            st.extend(ns.iter().cloned());
        }
    };
    while let Some(name) = stack.pop() {
        if !keep.insert(name.clone()) {
            continue;
        }
        if let Some(t) = name.table() {
            keep_tbls.insert(t.to_owned());
        }
        if let Name::Writer { source, .. } = &name {
            touch(source.split('@').next().unwrap_or(source), keep_tbls, stack);
        }
        if let Some(node) = graph.nodes.get(&name) {
            if let Node::Rows { over: Some(t), .. } = node {
                touch(t, keep_tbls, stack);
            }
            node.streams().iter().for_each(|s| touch(s, keep_tbls, stack));
            for p in node.params().values() {
                if let Param::Stream { table, .. } | Param::Result { table, .. } = p {
                    touch(table, keep_tbls, stack);
                }
            }
            if let Node::View { sql, .. } = node {
                all_tables
                    .iter()
                    .filter(|t| sql.contains(t.as_str()))
                    .for_each(|t| touch(t, keep_tbls, stack));
            }
        }
        for dep in graph.deps(&name) {
            if let Some(t) = dep.table() {
                keep_tbls.insert(t.to_owned());
            }
            if !keep.contains(&dep) {
                stack.push(dep);
            }
        }
        if let Some(t) = name.table()
            && let Some(ns) = by_table.get(t)
        {
            stack.extend(
                ns.iter().filter(|n| !matches!(n, Name::Column { .. }) && !keep.contains(*n)).cloned(),
            );
        }
    }
}

fn recompute_pruned_hashes(graph: &mut GraphSpec, out: &mut Lowered) {
    let mut roots: BTreeMap<(String, String), usize> = BTreeMap::new();
    for t in &out.tables {
        if t.options.create_only {
            root_ord(&mut roots, "__root_tbl__", &t.name);
            for (fname, _) in &t.fields {
                if !fname.starts_with('_') {
                    root_ord(&mut roots, &t.name, fname);
                }
            }
        }
    }
    out.edge_hashes.clear();
    out.ve_tables.clear();
    compute_structural_edge_hashes(graph, &KeepMap::default(), &mut roots, &mut out.edge_hashes);
    populate_ve_tables(graph, &out.tables, &out.seeds, &roots, &out.edge_hashes, &mut out.ve_tables);
    graph.edge_hashes = out.edge_hashes.clone();
    graph.ve_tables = out.ve_tables.clone();
}
