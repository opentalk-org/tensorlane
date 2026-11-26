//! Call keys and input identities known before the run (design §3.4, §3.5, §3.10): a node's
//! key hashes its own definition and the identity of everything it reads; the nodes of a
//! feedback loop share the loop's key; DDP group sizes are part of a streaming op's key.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use fg_core::{Hasher, Key};
use fg_protocol::{ArgValue, NodeKind, NodeSpec, Shape, TableSource};

use crate::index::{GraphIndex, InputKind};

/// What identities depend on outside the graph.
#[derive(Clone, Debug, Default)]
pub struct Inputs {
    /// Unlisted inputs and live tables at job start; pinned external snapshots under their
    /// SQL name (6.38).
    pub versions: BTreeMap<String, u64>,
    /// Table with writers → writer names the catalog records (any script); a writer this
    /// graph lacks makes the table "foreign".
    pub written_by: BTreeMap<String, Vec<String>>,
    /// `limit=`.
    pub limit: Option<u64>,
    /// op → its tombstone counter, and `refresh:<op>` → its refresh counter (5.53). Only the
    /// tombstone enters keys (4.2); the refresh counter enters the coverage digest (5.63).
    pub tombstones: BTreeMap<String, u64>,
    /// = JobPlan.listed (`GraphIndex::listed` .0).
    pub listed: BTreeSet<String>,
    /// = JobPlan.live_tables (`GraphIndex::listed` .1, plus editable reads under follow/limit).
    pub live_tables: BTreeSet<String>,
    /// table → ("" rows | column) → identity a succeeded earlier job wrote, unchanged since.
    pub recorded: BTreeMap<String, BTreeMap<String, Key>>,
}

/// Call keys and input identities of one plan, memoised.
pub struct Identities<'a> {
    index: &'a GraphIndex<'a>,
    inputs: &'a Inputs,
    nodes: HashMap<String, Key>,
    visiting: HashSet<String>,
    cycle: bool,
    /// Loops with a listed node and their keys; None until first asked.
    loops: Option<Vec<(BTreeSet<String>, Key)>>,
}

impl<'a> Identities<'a> {
    pub fn new(index: &'a GraphIndex<'a>, inputs: &'a Inputs) -> Self {
        Identities {
            index,
            inputs,
            nodes: HashMap::new(),
            visiting: HashSet::new(),
            cycle: false,
            loops: None,
        }
    }

    fn is_listed(&self, id: &str) -> bool {
        self.inputs.listed.contains(id)
    }

    /// Call key: "fg-in-loop"(loop key ‖ self key) inside a loop, else "fg-node"(self key ‖
    /// identity of each input table ‖ each Value argument's node key); then the op's
    /// tombstone counter, so a dropped cache starts new keys (4.2).
    pub fn node(&mut self, id: &str) -> Key {
        if let Some(k) = self.nodes.get(id) {
            return *k;
        }
        let Ok(node) = self.index.try_node(id) else {
            return Key::of(id.as_bytes());
        };
        // A column taking a Value computed from its own table reaches itself through that
        // table (`ValueOfOwnTable`): inside the cycle it is named by its id.
        if !self.visiting.insert(id.to_string()) {
            self.cycle = true;
            return Key::of(id.as_bytes());
        }
        let mut key = if let Some(loop_key) = self.loop_of(id) {
            let mut h = Hasher::new("fg-in-loop");
            h.raw(&loop_key.0).raw(&self.self_key(node).0);
            h.finish()
        } else {
            let whole_rows = |table: &str| {
                matches!(&node.kind, NodeKind::Call { args, .. }
                    if args.iter().any(|a| matches!(&a.value, ArgValue::Rows { table: t } if t == table)))
            };
            let whole_stream = |table: &str| {
                matches!(&node.kind, NodeKind::Call { args, .. }
                    if args.iter().any(|a| matches!(&a.value, ArgValue::Stream { table: t, column: None, .. } if t == table)))
            };
            let mut h = Hasher::new("fg-node");
            h.raw(&self.self_key(node).0);
            for t in self.index.inputs(id) {
                let columns = match t.kind {
                    InputKind::Value => continue,
                    InputKind::Rows => {
                        if t.columns.is_empty() || whole_rows(&t.table) {
                            None
                        } else {
                            Some(t.columns.as_slice())
                        }
                    }
                    InputKind::Stream => {
                        if t.columns.is_empty() || whole_stream(&t.table) {
                            None
                        } else {
                            Some(t.columns.as_slice())
                        }
                    }
                    _ => None,
                };
                let k = self.table_columns(&t.table, columns);
                h.field(t.table.as_bytes()).raw(&k.0);
            }
            if let NodeKind::Call { args, .. } = &node.kind {
                for a in args {
                    if let ArgValue::Value { node: v } = &a.value {
                        let k = self.node(v);
                        h.field(a.param.as_bytes()).raw(&k.0);
                    }
                }
            }
            if let Some(op) = self.index.op_of(id)
                && !op.init_values.is_empty()
            {
                let mut init_values: Vec<(&str, &str)> = op
                    .init_values
                    .iter()
                    .map(|v| (v.param.as_str(), v.node.as_str()))
                    .collect();
                init_values.sort_unstable();
                h.field(b"init");
                for (param, v) in init_values {
                    let k = self.node(v);
                    h.field(param.as_bytes()).raw(&k.0);
                }
            }
            h.finish()
        };
        if let Some(op) = self.index.op_of(id)
            && !op.name.starts_with("refresh:")
            && let Some(t) = self.inputs.tombstones.get(&op.name)
            && *t > 0
        {
            let mut h = Hasher::new("fg-tombstone");
            h.raw(&key.0).field(&t.to_le_bytes());
            key = h.finish();
        }
        self.visiting.remove(id);
        if self.visiting.is_empty() {
            self.cycle = false;
            self.nodes.insert(id.to_string(), key);
        } else if !self.cycle {
            self.nodes.insert(id.to_string(), key);
        }
        key
    }

    /// Input identity of a whole table (design §3.5): producer identities when computed in
    /// this job, recorded identity when unchanged, else "live"/"version" + version (+ limit).
    pub fn table(&mut self, table: &str) -> Key {
        self.table_columns(table, None)
    }

    /// hash(own self keys of non-pass-through members, sorted; identities of inputs from
    /// outside the loop, sorted).
    pub fn loop_key(&mut self, members: &[String]) -> Key {
        let mut own: Vec<Key> = Vec::new();
        let mut outside: BTreeMap<String, Key> = BTreeMap::new();
        for id in members {
            let Ok(node) = self.index.try_node(id) else {
                continue;
            };
            let passes_through =
                matches!(node.kind, NodeKind::View { .. }) && self.index.view(id).passes_through;
            if !passes_through {
                own.push(self.self_key(node));
            }
            for d in self.index.deps(node) {
                if members.iter().any(|m| m == d) {
                    continue;
                }
                let k = self.node(d);
                outside.insert(format!("node:{d}"), k);
            }
            for t in self.index.inputs(id) {
                let producers = self.index.producers(&t.table);
                let internal = producers.iter().any(|p| members.contains(p));
                if !internal && producers.is_empty() {
                    let k = self.table_columns(&t.table, Some(&[]));
                    outside.insert(format!("table:{}", t.table), k);
                }
            }
        }
        own.sort();
        let mut h = Hasher::new("fg-loop");
        for k in own {
            h.raw(&k.0);
        }
        let mut outside: Vec<Key> = outside.into_values().collect();
        outside.sort();
        for k in outside {
            h.raw(&k.0);
        }
        h.finish()
    }

    /// A node's own definition without what it reads; recorded per written column for the
    /// stale check (4.7 "code behind").
    pub fn code_key(&self, id: &str) -> Key {
        let mut h = Hasher::new("fg-code");
        if let Ok(node) = self.index.try_node(id) {
            definition(&mut h, self.index, node, None);
        }
        h.finish()
    }

    /// "fg-self": limit, definition, ranks.
    fn self_key(&self, node: &NodeSpec) -> Key {
        let mut h = Hasher::new("fg-self");
        if let Some(l) = self.inputs.limit {
            h.field(b"limit").field(&l.to_le_bytes());
        }
        definition(&mut h, self.index, node, Some(ranks(self.index, &node.id)));
        h.finish()
    }

    /// Whether a table with writers holds rows of writers this graph does not define.
    fn foreign(&self, table: &str) -> bool {
        let Ok(spec) = self.index.table(table) else {
            return false;
        };
        let TableSource::Writers { writers } = &spec.source else {
            return false;
        };
        self.inputs
            .written_by
            .get(table)
            .is_some_and(|names| names.iter().any(|n| !writers.iter().any(|w| &w.name == n)))
    }

    /// Whether `id` is currently being keyed, or waits on a Value of a node in `self.visiting`.
    fn depends_on_visiting<'b>(&'b self, id: &'b str) -> bool {
        let mut seen: HashSet<&'b str> = HashSet::new();
        let mut todo: Vec<&'b str> = vec![id];
        while let Some(cur) = todo.pop() {
            if self.visiting.contains(cur) {
                return true;
            }
            if !seen.insert(cur) {
                continue;
            }
            let Ok(node) = self.index.try_node(cur) else {
                continue;
            };
            if let NodeKind::Call { args, .. } = &node.kind {
                for a in args {
                    if let ArgValue::Value { node: v } = &a.value {
                        todo.push(v.as_str());
                    }
                }
            }
            if let Some(op) = self.index.op_of(cur) {
                for v in &op.init_values {
                    todo.push(v.node.as_str());
                }
            }
        }
        false
    }

    /// Identity of a table as read by a listed node: a table computed in this job by its
    /// producer's identity and those of its listed columns; an unlisted one the same way
    /// when its rows and columns are still what a succeeded run of those nodes wrote
    /// (`recorded`), else, like a live editable table, by its version at job start.
    /// `columns`: only these columns (a per-row read), else every listed column.
    fn table_columns(&mut self, table: &str, columns: Option<&[String]>) -> Key {
        let mut h = Hasher::new("fg-table");
        let inputs = self.inputs;
        let recorded = inputs.recorded.get(table);
        let producers: Vec<String> = self.index.producers(table).to_vec();
        let listed_producer = match producers.as_slice() {
            [p] if self.is_listed(p) => Some(p.clone()),
            _ => None,
        };
        // A table with writers is read as its writers' rows, like one producer's, when this
        // graph defines all of them; one that holds rows of other scripts' writers too is
        // read by its version, with the identities of the writers this job runs.
        let writers = matches!(
            self.index.table(table).map(|s| &s.source),
            Ok(TableSource::Writers { .. })
        );
        let foreign = self.foreign(table);
        if writers && foreign {
            for p in producers
                .iter()
                .filter(|p| self.is_listed(p))
                .cloned()
                .collect::<Vec<_>>()
            {
                let id = self.node(&p);
                h.field(b"writer").raw(&id.0);
            }
        }
        let all_listed = if writers && !foreign {
            self.writers_key(table)
        } else {
            None
        };
        match (
            all_listed,
            listed_producer,
            recorded.and_then(|r| r.get("")),
        ) {
            (Some(id), _, _) => {
                h.field(b"node").raw(&id.0);
            }
            (None, Some(p), _) if !writers => {
                let id = self.node(&p);
                h.field(b"node").raw(&id.0);
            }
            (None, _, Some(id)) if !writers || !foreign => {
                h.field(b"node").raw(&id.0);
            }
            _ => {
                let v = inputs.versions.get(table).copied().unwrap_or(0);
                let kind: &[u8] = if inputs.live_tables.contains(table) {
                    b"live"
                } else {
                    b"version"
                };
                h.field(kind)
                    .field(table.as_bytes())
                    .field(&v.to_le_bytes());
                // A root `limit=` caps is its first rows only.
                if let Some(l) = inputs.limit.filter(|_| inputs.live_tables.contains(table)) {
                    h.field(b"limit").field(&l.to_le_bytes());
                }
            }
        }
        if let Ok(spec) = self.index.table(table) {
            let cols: Vec<(String, Option<Key>, String)> = spec
                .columns
                .iter()
                .filter(|c| columns.is_none_or(|cs| cs.contains(&c.name)))
                .filter(|c| columns.is_some() || !self.depends_on_visiting(&c.node))
                .filter_map(|c| {
                    let id = match self.is_listed(&c.node) {
                        true => None,
                        false => Some(*recorded?.get(&c.name)?),
                    };
                    Some((c.name.clone(), id, c.node.clone()))
                })
                .collect();
            let mut resolved: Vec<(Option<String>, Key)> = cols
                .into_iter()
                .map(|(name, id, node)| {
                    let key = id.unwrap_or_else(|| self.node(&node));
                    // An unnamed column is named by its node id, which depends on definition
                    // order in the client; its node's identity names it instead.
                    let label = (!name.starts_with('~')).then_some(name);
                    (label, key)
                })
                .collect();
            resolved.sort();
            for (name, key) in resolved {
                if let Some(name) = name {
                    h.field(name.as_bytes());
                }
                h.raw(&key.0);
            }
        }
        h.finish()
    }

    /// Identity of the rows of a table with writers when this job runs every one of them:
    /// their identities in rank order.
    fn writers_key(&mut self, table: &str) -> Option<Key> {
        let producers: Vec<String> = self.index.producers(table).to_vec();
        if producers.is_empty() || !producers.iter().all(|p| self.is_listed(p)) {
            return None;
        }
        let mut h = Hasher::new("fg-writers");
        for p in producers {
            let id = self.node(&p);
            h.raw(&id.0);
        }
        Some(h.finish())
    }

    /// The key of the loop holding `id`. The loop keys are computed once, with loops treated
    /// as absent and a memo of their own (today's two passes, `C/streaming.rs` `plan`).
    fn loop_of(&mut self, id: &str) -> Option<Key> {
        if self.loops.is_none() {
            let sets: Vec<BTreeSet<String>> = self
                .index
                .loops()
                .into_iter()
                .filter(|l| l.iter().any(|n| self.is_listed(n)))
                .collect();
            let mut first = Identities {
                index: self.index,
                inputs: self.inputs,
                nodes: HashMap::new(),
                visiting: HashSet::new(),
                cycle: false,
                loops: Some(Vec::new()),
            };
            let keyed = sets
                .into_iter()
                .map(|l| {
                    let members: Vec<String> = l.iter().cloned().collect();
                    let k = first.loop_key(&members);
                    (l, k)
                })
                .collect();
            self.loops = Some(keyed);
        }
        self.loops
            .as_ref()?
            .iter()
            .find(|(l, _)| l.contains(id))
            .map(|(_, k)| *k)
    }
}

/// Hash of a node's definition: a Call's key_base (+ ranks, + op key for an actor); a View's
/// normalized SQL and params; an Of's type and fields; a Graph's key. An unpinned external
/// read in a stored view is refused at planning (`ExternalUnversioned`, 6.38), so no fresh id
/// is drawn.
fn definition(h: &mut Hasher, index: &GraphIndex, node: &NodeSpec, ranks: Option<u32>) {
    match &node.kind {
        NodeKind::Call {
            key_base,
            shape,
            op,
            ..
        } => {
            h.raw(&key_base.0);
            if let Some(r) = ranks {
                h.field(&r.to_le_bytes());
            }
            // An actor's key base names its log only (design §3.11).
            if *shape == Shape::Actor
                && let Ok(o) = index.op(op)
            {
                h.raw(&o.op_key.0);
            }
        }
        NodeKind::View { params, .. } => {
            h.field(index.view(&node.id).normalized.as_bytes());
            h.field(serde_json::to_string(params).unwrap_or_default().as_bytes());
        }
        NodeKind::Of {
            type_name, fields, ..
        } => {
            h.field(type_name.as_bytes());
            h.field(serde_json::to_string(fields).unwrap_or_default().as_bytes());
        }
        NodeKind::Graph { key, .. } => {
            h.raw(&key.0);
        }
    }
}

/// The group size of a streaming op without `by=` or an actor (part of its key, design §1
/// rule 5). A `store=False` op runs inside its reader, whatever worker serves it: one call.
pub fn ranks(index: &GraphIndex, id: &str) -> u32 {
    let Ok(node) = index.try_node(id) else {
        return 1;
    };
    match &node.kind {
        NodeKind::Call { op, shape, .. }
            if matches!(shape, Shape::Stream | Shape::Reduce | Shape::Actor)
                && index
                    .op(op)
                    .is_ok_and(|o| o.options.by.is_none() && o.options.store) =>
        {
            worker_count(index, op)
        }
        _ => 1,
    }
}

/// `count` of the worker serving an op (1 on the implicit default worker).
fn worker_count(index: &GraphIndex, op: &str) -> u32 {
    index
        .spec
        .workers
        .iter()
        .find(|w| w.ops.iter().any(|o| o == op))
        .map(|w| w.count.max(1))
        .unwrap_or(1)
}

/// Key of partition `part` of `parts` of a call site; `key` when parts ≤ 1.
pub fn derive(key: &Key, part: u32, parts: u32) -> Key {
    if parts <= 1 {
        return *key;
    }
    let mut h = Hasher::new("fg-partition");
    h.raw(&key.0)
        .field(&part.to_le_bytes())
        .field(&parts.to_le_bytes());
    h.finish()
}

/// The op key `fg.ops` shows for DDP groups; `op_key` when ranks ≤ 1.
pub fn group_op_key(op_key: &Key, ranks: u32) -> Key {
    if ranks <= 1 {
        return *op_key;
    }
    let mut h = Hasher::new("fg-group");
    h.raw(&op_key.0).field(&ranks.to_le_bytes());
    h.finish()
}

/// The call key of a source call's `.result` record: "fg-call"(key_base).
pub fn result_call_key(key_base: &Key) -> Key {
    let mut h = Hasher::new("fg-call");
    h.raw(&key_base.0);
    h.finish()
}

#[cfg(test)]
mod tests {
    use fg_protocol::GraphSpec;

    use super::*;

    fn spec() -> GraphSpec {
        serde_json::from_value(serde_json::json!({
            "ops": [{"name": "count", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                      "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "text", "stream": false}],
                      "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}],
            "nodes": [
                {"id": "n1", "kind": "call", "op": "count", "shape": "row", "key_base": "1".repeat(64), "row_table": "docs",
                 "args": [{"param": "text", "arg": "column", "table": "docs", "column": "text", "fields": []}]}
            ],
            "tables": [{"name": "docs", "source": "editable", "named": true, "columns": [{"name": "words", "node": "n1", "stored": true}]}]
        }))
        .unwrap()
    }

    #[test]
    fn a_tombstone_and_a_new_version_start_new_keys() {
        let s = spec();
        let index = GraphIndex::new(&s).unwrap();
        let mut inputs = Inputs {
            listed: BTreeSet::from(["n1".to_string()]),
            ..Inputs::default()
        };
        inputs.versions.insert("docs".into(), 3);
        let base = Identities::new(&index, &inputs).node("n1");
        assert_eq!(base, Identities::new(&index, &inputs).node("n1"), "stable");
        let mut dropped = inputs.clone();
        dropped.tombstones.insert("count".into(), 1);
        assert_ne!(base, Identities::new(&index, &dropped).node("n1"));
        let mut refreshed = inputs.clone();
        refreshed.tombstones.insert("refresh:count".into(), 1);
        assert_eq!(
            base,
            Identities::new(&index, &refreshed).node("n1"),
            "refresh= enters the coverage digest, not the key"
        );
        let mut later = inputs.clone();
        later.versions.insert("docs".into(), 4);
        assert_ne!(base, Identities::new(&index, &later).node("n1"));
    }

    #[test]
    fn derived_keys_change_only_with_several_parts() {
        let k = Key::of(b"k");
        assert_eq!(derive(&k, 0, 1), k);
        assert_ne!(derive(&k, 0, 2), derive(&k, 1, 2));
        assert_eq!(group_op_key(&k, 1), k);
        assert_ne!(group_op_key(&k, 4), k);
        assert_ne!(result_call_key(&k), k);
    }

    #[test]
    fn init_values_invalidate_downstream_node_key_and_ignore_order() {
        let make = |train_key: &str, init_values: serde_json::Value| -> GraphSpec {
            serde_json::from_value(serde_json::json!({
                "ops": [
                    {"name": "train", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "xs", "stream": true}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                    {"name": "score", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": true, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                     "init_values": init_values,
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
                ],
                "nodes": [
                    {"id": "t1", "kind": "call", "op": "train", "shape": "reduce", "key_base": train_key.repeat(64), "row_table": null,
                     "args": [{"param": "xs", "arg": "stream", "table": "docs"}]},
                    {"id": "t2", "kind": "call", "op": "train", "shape": "reduce", "key_base": "9".repeat(64), "row_table": null,
                     "args": [{"param": "xs", "arg": "stream", "table": "docs"}]},
                    {"id": "s1", "kind": "call", "op": "score", "shape": "row", "key_base": "2".repeat(64), "row_table": "docs",
                     "args": [{"param": "x", "arg": "column", "table": "docs", "column": "text", "fields": []}]}
                ],
                "tables": [{"name": "docs", "source": "editable", "named": true, "columns": [{"name": "score", "node": "s1", "stored": true}]}]
            }))
            .unwrap()
        };
        let mut inputs = Inputs {
            listed: BTreeSet::from(["t1".into(), "t2".into(), "s1".into()]),
            ..Inputs::default()
        };
        inputs.versions.insert("docs".into(), 1);
        let ab = serde_json::json!([{"param": "a", "node": "t1"}, {"param": "b", "node": "t2"}]);
        let ba = serde_json::json!([{"param": "b", "node": "t2"}, {"param": "a", "node": "t1"}]);
        let s_ab = make("3", ab);
        let s_ba = make("3", ba);
        let s_retrained = make(
            "4",
            serde_json::json!([{"param": "a", "node": "t1"}, {"param": "b", "node": "t2"}]),
        );
        let k_ab = Identities::new(&GraphIndex::new(&s_ab).unwrap(), &inputs).node("s1");
        let k_ba = Identities::new(&GraphIndex::new(&s_ba).unwrap(), &inputs).node("s1");
        let k_retrained =
            Identities::new(&GraphIndex::new(&s_retrained).unwrap(), &inputs).node("s1");
        assert_eq!(k_ab, k_ba, "init_values order must not affect key");
        assert_ne!(
            k_ab, k_retrained,
            "retraining init Value must invalidate downstream op"
        );
    }

    #[test]
    fn whole_row_rows_and_single_column_stream_hash_exact_columns() {
        let make = |a_key: &str, b_key: &str| -> GraphSpec {
            serde_json::from_value(serde_json::json!({
                "ops": [
                    {"name": "fa", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                    {"name": "fb", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                    {"name": "expand_row", "op_key": "2".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": true, "params": [{"name": "row", "stream": false}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                    {"name": "train_col", "op_key": "3".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "xs", "stream": true}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
                ],
                "nodes": [
                    {"id": "na", "kind": "call", "op": "fa", "shape": "row", "key_base": a_key.repeat(64), "row_table": "t",
                     "args": [{"param": "x", "arg": "column", "table": "t", "column": "raw", "fields": []}]},
                    {"id": "nb", "kind": "call", "op": "fb", "shape": "row", "key_base": b_key.repeat(64), "row_table": "t",
                     "args": [{"param": "x", "arg": "column", "table": "t", "column": "raw", "fields": []}]},
                    {"id": "nr", "kind": "call", "op": "expand_row", "shape": "expand", "key_base": "4".repeat(64), "row_table": "t",
                     "args": [{"param": "row", "arg": "rows", "table": "t"}]},
                    {"id": "ns", "kind": "call", "op": "train_col", "shape": "reduce", "key_base": "5".repeat(64), "row_table": null,
                     "args": [{"param": "xs", "arg": "stream", "table": "t", "column": "a"}]}
                ],
                "tables": [
                    {"name": "t", "source": "editable", "named": true, "columns": [
                        {"name": "a", "node": "na", "stored": true},
                        {"name": "b", "node": "nb", "stored": true}
                    ]},
                    {"name": "out", "source": "node", "node": "nr", "named": true, "columns": []}
                ]
            }))
            .unwrap()
        };
        let mut inputs = Inputs {
            listed: BTreeSet::from(["na".into(), "nb".into(), "nr".into(), "ns".into()]),
            ..Inputs::default()
        };
        inputs.versions.insert("t".into(), 1);
        let s0 = make("a", "b");
        let s_a = make("c", "b");
        let s_b = make("a", "d");
        let k0_nr = Identities::new(&GraphIndex::new(&s0).unwrap(), &inputs).node("nr");
        let ka_nr = Identities::new(&GraphIndex::new(&s_a).unwrap(), &inputs).node("nr");
        let kb_nr = Identities::new(&GraphIndex::new(&s_b).unwrap(), &inputs).node("nr");
        assert_ne!(
            k0_nr, ka_nr,
            "whole-row Rows must invalidate when t.a changes"
        );
        assert_ne!(
            k0_nr, kb_nr,
            "whole-row Rows must invalidate when t.b changes"
        );

        let k0_ns = Identities::new(&GraphIndex::new(&s0).unwrap(), &inputs).node("ns");
        let ka_ns = Identities::new(&GraphIndex::new(&s_a).unwrap(), &inputs).node("ns");
        let kb_ns = Identities::new(&GraphIndex::new(&s_b).unwrap(), &inputs).node("ns");
        assert_ne!(k0_ns, ka_ns, "train(t.a) must invalidate when t.a changes");
        assert_eq!(
            k0_ns, kb_ns,
            "train(t.a) must not invalidate when unrelated t.b changes"
        );
    }

    #[test]
    fn table_columns_definition_order_does_not_change_key() {
        let make = |cols: serde_json::Value| -> GraphSpec {
            serde_json::from_value(serde_json::json!({
                "ops": [
                    {"name": "fa", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                    {"name": "fb", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                     "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}],
                     "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
                ],
                "nodes": [
                    {"id": "na", "kind": "call", "op": "fa", "shape": "row", "key_base": "a".repeat(64), "row_table": "t",
                     "args": [{"param": "x", "arg": "column", "table": "t", "column": "raw", "fields": []}]},
                    {"id": "nb", "kind": "call", "op": "fb", "shape": "row", "key_base": "b".repeat(64), "row_table": "t",
                     "args": [{"param": "x", "arg": "column", "table": "t", "column": "raw", "fields": []}]}
                ],
                "tables": [{"name": "t", "source": "editable", "named": true, "columns": cols}]
            }))
            .unwrap()
        };
        let mut inputs = Inputs {
            listed: BTreeSet::from(["na".into(), "nb".into()]),
            ..Inputs::default()
        };
        inputs.versions.insert("t".into(), 1);
        let ab = make(serde_json::json!([
            {"name": "a", "node": "na", "stored": true},
            {"name": "b", "node": "nb", "stored": true}
        ]));
        let ba = make(serde_json::json!([
            {"name": "b", "node": "nb", "stored": true},
            {"name": "a", "node": "na", "stored": true}
        ]));
        assert_eq!(
            Identities::new(&GraphIndex::new(&ab).unwrap(), &inputs).table("t"),
            Identities::new(&GraphIndex::new(&ba).unwrap(), &inputs).table("t"),
        );
    }

    #[test]
    fn whole_table_reader_skips_columns_waiting_on_its_own_value() {
        let spec: GraphSpec = serde_json::from_value(serde_json::json!({
            "ops": [
                {"name": "fit", "op_key": "0".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "rows", "stream": true}],
                 "options": {"batch": null, "by": null, "key": "id", "store": false, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}},
                {"name": "score", "op_key": "1".repeat(64), "code_hash": "", "packages": {}, "reaches": [], "init": "", "doc": null,
                 "is_class": false, "is_async": false, "is_generator": false, "params": [{"name": "x", "stream": false}, {"name": "model", "stream": false}],
                 "options": {"batch": null, "by": null, "key": "id", "store": true, "concurrency": 1, "retries": 3, "timeout": null, "resume": null}}
            ],
            "nodes": [
                {"id": "n_fit", "kind": "call", "op": "fit", "shape": "reduce", "key_base": "a".repeat(64), "row_table": null,
                 "args": [{"param": "rows", "arg": "stream", "table": "nums"}]},
                {"id": "n_score", "kind": "call", "op": "score", "shape": "row", "key_base": "b".repeat(64), "row_table": "nums",
                 "args": [
                     {"param": "x", "arg": "column", "table": "nums", "column": "x", "fields": []},
                     {"param": "model", "arg": "value", "node": "n_fit"}
                 ]}
            ],
            "tables": [{"name": "nums", "source": "editable", "named": true, "columns": [
                {"name": "s", "node": "n_score", "stored": true}
            ]}]
        }))
        .unwrap();
        let index = GraphIndex::new(&spec).unwrap();
        let mut inputs = Inputs {
            listed: BTreeSet::from(["n_fit".into(), "n_score".into()]),
            ..Inputs::default()
        };
        inputs.versions.insert("nums".into(), 1);
        let mut a = Identities::new(&index, &inputs);
        let fit_first = a.node("n_fit");
        let score_after = a.node("n_score");
        let mut b = Identities::new(&index, &inputs);
        let score_first = b.node("n_score");
        let fit_after = b.node("n_fit");
        assert_eq!(fit_first, fit_after, "fit key must be independent of visit order");
        assert_eq!(score_first, score_after, "score key must be independent of visit order");
    }
}
