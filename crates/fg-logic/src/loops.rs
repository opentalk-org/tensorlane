//! Loop components and `count=N` / `by=` rules (core-model §2, §5).
//!
//! A loop component is a strongly connected component of the graph's read edges with a cycle.
//! Selecting a member runs the whole component; it runs as one stage set and one chain, whose key
//! covers its members and its external inputs only, so a retraction between members never
//! invalidates the loop (§4 #15). Every row written inside it gets `[block, i]` (`shape::plan`).
//!
//! A `count=N` group closes link m once every rank has yielded checkpoint m; the link's state
//! digest is over the ranks' digests in rank order. `by=` routes each row by `hash(key) mod P`.

use crate::chain::Change;
use crate::ir::{GraphSpec, Name, Node, Selection, Store};
use fg_model::ids::{Domain, Key, Pos, PosRange};
use std::collections::{BTreeMap, BTreeSet};

/// The tables each view reads, from SQL planning.
pub type ViewReads = BTreeMap<String, BTreeSet<String>>;

/// The nodes `name` reads: its IR deps, the rows an expansion runs over, and a view's tables.
pub fn reads(g: &GraphSpec, name: &Name, view_reads: &ViewReads) -> Vec<Name> {
    let tables: Vec<&str> = match (name, g.nodes.get(name)) {
        (Name::View(v), _) => view_reads.get(v).into_iter().flatten().map(String::as_str).collect(),
        (Name::Column { table, .. }, _) => vec![table],
        (_, Some(Node::Rows { over: Some(t), .. })) => vec![t],
        _ => vec![],
    };
    let unstored = |n: &Node| matches!(n, Node::Column { store: Store::Unstored, .. });
    let rows = |n: &Name| !matches!(n, Name::Column { .. }) || !matches!(name, Name::Column { .. });
    let of =
        |(n, node): &(&Name, &Node)| tables.contains(&n.table().unwrap_or("")) && !unstored(node) && rows(n);
    let mut out = g.deps(name);
    out.extend(g.nodes.iter().filter(of).map(|(n, _)| n.clone()));
    out.sort();
    out.dedup();
    out
}

/// The loop components, members sorted, in name order of their first member: the strongly
/// connected sets of `reads` with a cycle (Kosaraju, linear in the edges).
pub fn components(g: &GraphSpec, view_reads: &ViewReads) -> Vec<Vec<Name>> {
    let names: Vec<&Name> = g.nodes.keys().collect();
    let at: BTreeMap<&Name, usize> = names.iter().enumerate().map(|(i, n)| (*n, i)).collect();
    let edges = |n: &Name| reads(g, n, view_reads).iter().filter_map(|m| at.get(m).copied()).collect();
    let adj: Vec<Vec<usize>> = names.iter().map(|n| edges(n)).collect();
    let mut radj = vec![vec![]; names.len()];
    adj.iter().enumerate().for_each(|(i, a)| a.iter().for_each(|&j| radj[j].push(i)));
    let (mut seen, mut order) = (vec![false; names.len()], vec![]);
    for s in 0..names.len() {
        let mut stack = vec![(s, 0)];
        while let Some((v, k)) = stack.pop() {
            if k == 0 && std::mem::replace(&mut seen[v], true) {
                continue;
            }
            match adj[v].get(k) {
                Some(&w) => stack.extend([(v, k + 1)].into_iter().chain((!seen[w]).then_some((w, 0)))),
                None => order.push(v),
            }
        }
    }
    let (mut done, mut out) = (vec![false; names.len()], vec![]);
    for &s in order.iter().rev() {
        if std::mem::replace(&mut done[s], true) {
            continue;
        }
        let (mut stack, mut members) = (vec![s], vec![]);
        while let Some(v) = stack.pop() {
            members.push(names[v].clone());
            stack.extend(radj[v].iter().filter(|&&w| !std::mem::replace(&mut done[w], true)));
        }
        if members.len() > 1 || adj[s].contains(&s) {
            members.sort();
            out.push(members);
        }
    }
    out.sort();
    out
}

/// Selecting a member runs its whole component.
pub fn include(sel: &mut Selection, components: &[Vec<Name>]) {
    let touched: Vec<&Vec<Name>> =
        components.iter().filter(|c| c.iter().any(|m| sel.run.contains(m))).collect();
    for comp in touched {
        comp.iter().for_each(|m| _ = sel.read.remove(m));
        sel.run.extend(comp.iter().cloned());
    }
}

/// The tables a component reads that no member writes, sorted: a loop link's `ReadSpan.producer`
/// indexes them.
pub fn inputs(g: &GraphSpec, component: &[Name], view_reads: &ViewReads) -> Vec<String> {
    let mut read = BTreeSet::new();
    for name in component {
        let node = g.nodes.get(name);
        match (name, node) {
            (Name::View(v), _) => read.extend(view_reads.get(v).into_iter().flatten().map(String::as_str)),
            (Name::Column { table, .. } | Name::Writer { source: table, .. }, _) => {
                _ = read.insert(table.as_str())
            }
            (_, Some(Node::Rows { over: Some(t), .. })) => _ = read.insert(t.as_str()),
            _ => {}
        }
        read.extend(node.map(Node::streams).unwrap_or_default());
    }
    let written: BTreeSet<&str> = component.iter().filter_map(Name::table).collect();
    read.difference(&written).map(|t| t.to_string()).collect()
}

/// A loop chain's F4 changes, per changed table: those of its inputs; a member's rows never count.
pub fn changes(inputs: &[String], changed: &[(String, Pos)]) -> Vec<Change> {
    let producer = |t: &String| inputs.iter().position(|i| i == t).map(|p| p as u32);
    let change =
        |(t, at): &(String, Pos)| Some(Change { producer: producer(t)?, at: at.clone(), deleted: false });
    changed.iter().filter_map(change).collect()
}

/// The loop's call key: every member's identity (op key and constants, view SQL and params, writer)
/// and the keys of its external inputs. Placement and speed options never enter.
pub fn loop_key(g: &GraphSpec, component: &[Name], inputs: &[Key]) -> Key {
    let mut parts: Vec<Vec<u8>> = vec![b"loop".to_vec()];
    for name in component {
        parts.push(serde_json::to_vec(name).expect("names serialize"));
        parts.extend(match g.nodes.get(name).expect("members are in the graph") {
            Node::Column { op, constants, .. }
            | Node::Value { op, constants, .. }
            | Node::Actor { op, constants, .. } => {
                vec![op.op_key.0.to_vec(), constants.0.to_vec()]
            }
            Node::Rows { op, constants, over, .. } => {
                vec![
                    op.op_key.0.to_vec(),
                    constants.0.to_vec(),
                    over.clone().unwrap_or_default().into_bytes(),
                ]
            }
            Node::View { sql, params } => vec![sql.clone().into_bytes(), params.clone().into_bytes()],
            Node::Writer { column, .. } => vec![column.clone().unwrap_or_default().into_bytes()],
        });
    }
    parts.extend(inputs.iter().map(|k| k.0.to_vec()));
    Key::derive(Domain::Cell, &parts.iter().map(Vec::as_slice).collect::<Vec<_>>())
}

/// The state digests of a group's closed links: link m closes once every rank yielded checkpoint
/// m, and its digest is over the ranks' digests in rank order.
pub fn group_links(ranks: &[Vec<Key>]) -> Vec<Key> {
    let closed = ranks.iter().map(Vec::len).min().unwrap_or(0);
    let link = |m: usize| {
        let parts: Vec<&[u8]> =
            [&b"group"[..]].into_iter().chain(ranks.iter().map(|r| &r[m].0[..])).collect();
        Key::derive(Domain::Link, &parts)
    };
    (0..closed).map(link).collect()
}

/// Restarting a group at link `j`: every rank's rows from link `j` on.
pub fn group_voids(blocks: &[i64], j: u64) -> Vec<PosRange> {
    blocks.iter().map(|&b| crate::voids::from_link(b, j)).collect()
}

/// The bucket of a row whose `by=` value hashes to `key`: per row, never per shard.
pub fn bucket_of(key: &Key, buckets: u32) -> u32 {
    let hash = u64::from_le_bytes(key.0[..8].try_into().unwrap());
    (hash % u64::from(buckets)) as u32
}

/// The writer that copies the unnamed op output `name` (a derived `_` table), with its rank.
pub fn writer_of<'a>(g: &'a GraphSpec, name: &Name) -> Option<(&'a str, Option<i64>)> {
    let Name::Rows(rows) = name else { return None };
    g.nodes.iter().find_map(|(n, node)| match (n, node) {
        (Name::Writer { table, source }, Node::Writer { rank, .. })
            if source == rows && rows.starts_with('_') =>
        {
            Some((table.as_str(), *rank))
        }
        _ => None,
    })
}

/// The table `name`'s lease writes: an unnamed op output that a writer copies is written straight
/// into the writer's table under the writer's rank, so the table keeps its rows across runs.
pub fn output_table<'a>(g: &'a GraphSpec, name: &'a Name) -> Option<&'a str> {
    writer_of(g, name).map(|w| w.0).or(name.table())
}

#[cfg(test)]
#[path = "tests/loops.rs"]
mod tests;
