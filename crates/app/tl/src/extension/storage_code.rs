//! Which code is behind the results of a store that have no name, and behind those in its unit cache.
#[cfg(test)]
mod tests;

use serde_json::{Value, json};
use tl_api::Revision;
use tl_core::{Hash, Map, Result, Set};
use tl_engine::{StorageIntermediate, StorageOther, StoredTable};
use tl_graph::{Compilation, NodeId, OpKind, OpNode};
use tl_run::Caller;

use super::HostOperations;
use super::code::{compiled, find};

/// What no code of today explains.
const UNKNOWN: &str = "Other intermediates";
/// What the cache has of operations that the code no longer has, and what it has from before it recorded them.
const GONE: &str = "Other operations";
const UNTAGGED: &str = "Untagged cache";
/// What a loop keeps of its iterations besides the results of their operations.
const CHECKPOINTS: &str = "checkpoints";
/// Iterations of a loop that are told apart by their nodes. Later ones go by the hashes of their operations.
const MAX_REPLAY: u32 = 4_096;

/// Results by what they are called: how many there are, and what they take.
#[derive(Default)]
struct Items(Map<String, (u64, u64)>);

impl Items {
    fn add(&mut self, label: String, bytes: u64) {
        let (count, sum) = self.0.entry(label).or_default();
        (*count, *sum) = (*count + 1, sum.saturating_add(bytes));
    }

    fn bytes(&self) -> u64 {
        self.0.values().fold(0, |sum, (_, bytes)| sum.saturating_add(*bytes))
    }

    /// The largest first.
    fn list(self) -> Vec<Value> {
        let mut items: Vec<_> = self.0.into_iter().collect();
        items.sort_by_key(|(_, (_, bytes))| std::cmp::Reverse(*bytes));
        let item = |(label, (count, bytes))| json!({ "label": label, "count": count, "bytes": bytes });
        items.into_iter().map(item).collect()
    }
}

struct LoopCode {
    label: String,
    op_hash: Hash,
    /// What the operations of its body are called, in each iteration that the store has.
    nodes: Map<NodeId, String>,
    /// The same by hash, for iterations over other inputs. Empty where operations with different names have the same.
    hashes: Map<Hash, Option<String>>,
}

/// What the source says about the operations of a store.
#[derive(Default)]
pub(super) struct StorageCode {
    /// Functions by the hash of their operation, also those inside of loops.
    functions: Map<Hash, String>,
    /// Operations outside of loops, and those that read each of them.
    nodes: Map<NodeId, String>,
    readers: Map<NodeId, Vec<NodeId>>,
    /// Tables with rows or columns of an operation.
    tables: Map<NodeId, Set<String>>,
    loops: Map<NodeId, LoopCode>,
}

/// Where the bytes of a result count.
enum Place {
    /// By its number.
    Table(usize, String),
    Loop(NodeId, String),
    Rest(String),
}

fn function(node: &OpNode) -> &str {
    match &node.kind {
        OpKind::Compute { call, .. } => &call.symbol,
        OpKind::Sql(_) => "sql",
        OpKind::Union => "union",
        OpKind::Input(_) => "input",
        OpKind::Loop { .. } => "loop",
    }
}

/// `Loop` with the names that its results have where they are declared, in the order of the source.
fn loop_label(code: &Compilation, id: &NodeId) -> String {
    let names = code.names.tables.iter().filter(|(_, table)| {
        // An extension of a result reads the loop, and is none of its results.
        table.row.node == *id && table.columns.values().all(|column| column.node == *id)
    });
    let declared = names.filter_map(|(key, _)| {
        let (file, name) = tl_lang::split(key);
        let (home, offset) = code.names.definitions.get(key)?;
        (home == file && !name.contains('.')).then_some((file, *offset, name))
    });
    let mut names: Vec<_> = declared.collect();
    names.sort_unstable();
    let names: Vec<_> = names.into_iter().map(|(_, _, name)| name).collect();
    if names.is_empty() { "Loop".into() } else { format!("Loop ({})", names.join(", ")) }
}

impl LoopCode {
    /// `names` has the names of the body by port. An operation without one of its own is called like its function.
    fn new(
        code: &Compilation,
        node: &OpNode,
        names: &Map<String, String>,
        stored: &Set<NodeId>,
    ) -> Option<Self> {
        let OpKind::Loop { body, bindings, stop_cond, max_iters } = &node.kind else { return None };
        let mut bound = Map::<&NodeId, Vec<(&String, bool)>>::new();
        for (port, export) in &bindings.exports {
            let whole = export.columns.iter().all(|column| column.node == export.row.node);
            if let Some(name) = names.get(port) {
                bound.entry(&export.row.node).or_default().push((name, whole));
            }
        }
        let (mut nodes, mut hashes) = (Map::new(), Map::<Hash, Option<String>>::new());
        for (id, inner) in &body.nodes {
            let label = match bound.get(id).map(Vec::as_slice) {
                // With columns of others, or as one of several outputs, a name does not stand for the operation.
                Some([(name, true)]) => (*name).clone(),
                _ => function(inner).to_owned(),
            };
            let known = hashes.entry(inner.op_hash.clone()).or_insert_with(|| Some(label.clone()));
            if known.as_ref().is_some_and(|known| *known != label) {
                *known = None;
            }
            nodes.insert(id.clone(), label);
        }
        // Unions, for one, have the same hash whatever they read, so only the nodes tell them apart, as they do for equal
        // conditions of two loops. This ends with the first iteration that adds nothing stored, which also comes when
        // the iterations no longer differ.
        let labels = nodes.clone();
        let most = max_iters.unwrap_or(MAX_REPLAY).min(MAX_REPLAY);
        let (mut matched, mut last) = (Set::new(), None);
        while let Ok(next) = tl_graph::iteration(node, last.as_ref()) {
            let before = matched.len();
            let made = next.ids.iter().filter(|(_, id)| next.nodes.contains_key(*id));
            let made = made.filter_map(|(template, id)| Some((id, labels.get(template)?.as_str())));
            let until = next.until.as_ref().map(|until| (&until.id, "until"));
            for (id, label) in made.chain(until).filter(|(id, _)| stored.contains(*id)) {
                if matched.insert(id.clone()) {
                    nodes.insert(id.clone(), label.to_owned());
                }
            }
            if matched.len() == before || next.number >= most {
                break;
            }
            last = Some(next);
        }
        if let Some(condition) = stop_cond {
            hashes.insert(tl_graph::until_hash(condition), Some("until".into()));
        }
        Some(Self { label: loop_label(code, &node.id), op_hash: node.op_hash.clone(), nodes, hashes })
    }
}

impl StorageCode {
    /// The code of the branch. Its sizes are worth showing without that, which can be gone or no longer compile.
    /// `other` has the results that it is to explain.
    pub async fn read(host: &HostOperations, caller: &Caller, branch: &str, other: &StorageOther) -> Self {
        if other.intermediates.is_empty() && other.unit_cache.is_empty() {
            return Self::default();
        }
        let stored = other.intermediates.iter().map(|result| result.node.clone()).collect();
        let read = async {
            let (code, _) = find(host, caller, branch, Revision::Head).await?;
            compiled(host, code, move |code, files| Self::new(code, &|file| files.text(file), &stored)).await
        };
        read.await.unwrap_or_default()
    }

    fn new(code: &Compilation, text: &dyn Fn(&str) -> Result<String>, stored: &Set<NodeId>) -> Self {
        let mut found = Self::default();
        for (name, table) in &code.names.tables {
            for id in table.columns.values().map(|column| &column.node).chain([&table.row.node]) {
                found.tables.entry(id.clone()).or_default().insert(name.clone());
            }
        }
        for (id, node) in &code.graph.nodes {
            for input in node.inputs.values() {
                found.readers.entry(input.node.clone()).or_default().push(id.clone());
            }
            let mut label = function(node).to_owned();
            // A body that cannot be read again only lacks the names of its variables.
            let names = || tl_lsp::loop_names(code, text, id).unwrap_or_default();
            if matches!(node.kind, OpKind::Loop { .. })
                && let Some(inner) = LoopCode::new(code, node, &names(), stored)
            {
                label.clone_from(&inner.label);
                found.loops.insert(id.clone(), inner);
            }
            if let OpKind::Loop { body, stop_cond, .. } = &node.kind {
                for inner in body.nodes.values() {
                    found.functions.insert(inner.op_hash.clone(), function(inner).to_owned());
                }
                let until = stop_cond.as_deref().map(tl_graph::until_hash);
                found.functions.extend(until.map(|hash| (hash, "until".to_owned())));
            }
            found.functions.insert(node.op_hash.clone(), label.clone());
            found.nodes.insert(id.clone(), label);
        }
        found
    }

    /// The only table that uses a result, through other results without a name. `known` has the stored tables.
    fn owner(&self, node: &NodeId, known: &Map<&str, usize>) -> Option<usize> {
        let (mut owners, mut seen, mut queue) = (Set::new(), Set::new(), vec![node]);
        while let Some(id) = queue.pop() {
            if !seen.insert(id) {
                continue;
            }
            match self.tables.get(id) {
                // Several names can stand for one table.
                Some(names) => owners.extend(names.iter().map(|name| known.get(name.as_str()).copied())),
                None => queue.extend(self.readers.get(id).into_iter().flatten()),
            }
        }
        // One that is not stored uses it too.
        if owners.len() == 1 { owners.pop_first().flatten() } else { None }
    }

    fn place(&self, result: &StorageIntermediate, known: &Map<&str, usize>) -> Place {
        let StorageIntermediate { node, op_hash, loop_node, .. } = result;
        if loop_node.is_some() || self.loops.contains_key(node) {
            // The same loop over other inputs is another node.
            let same = || self.loops.iter().find(|(_, code)| Some(&code.op_hash) == op_hash.as_ref());
            let id = self.loops.get_key_value(node).or_else(same).map(|(id, _)| id);
            return id.map_or_else(
                || Place::Rest(UNKNOWN.into()),
                |id| Place::Loop(id.clone(), CHECKPOINTS.into()),
            );
        }
        if let Some(label) = self.nodes.get(node) {
            return match self.owner(node, known) {
                Some(table) => Place::Table(table, label.clone()),
                None => Place::Rest(label.clone()),
            };
        }
        let function = op_hash.as_ref().and_then(|hash| self.functions.get(hash));
        let function = || function.cloned().unwrap_or_else(|| UNKNOWN.into());
        if let Some((id, label)) = self.loops.iter().find_map(|(id, code)| Some((id, code.nodes.get(node)?)))
        {
            return Place::Loop(id.clone(), label.clone());
        }
        let mut with_hash =
            self.loops.iter().filter_map(|(id, code)| Some((id, code.hashes.get(op_hash.as_ref()?)?)));
        match (with_hash.next(), with_hash.next()) {
            (Some((id, label)), None) => Place::Loop(id.clone(), label.clone().unwrap_or_else(function)),
            // Nothing tells which of several loops it was.
            _ => Place::Rest(function()),
        }
    }

    /// Move what only one table uses from `other` to that table, and name the rest. Returns what each table got, and
    /// the answer for `other`.
    pub fn attribute(
        &self,
        tables: &mut [StoredTable],
        other: &mut StorageOther,
    ) -> (Vec<Vec<Value>>, Value) {
        let names = tables.iter().enumerate();
        let known = names.flat_map(|(i, table)| table.names.iter().map(move |name| (name.as_str(), i)));
        let known: Map<_, _> = known.collect();
        let mut folded: Vec<Items> = tables.iter().map(|_| Items::default()).collect();
        let (mut loops, mut rest) = (Map::<NodeId, Items>::new(), Items::default());
        for result in &other.intermediates {
            let (items, label) = match self.place(result, &known) {
                Place::Table(table, label) => (&mut folded[table], label),
                Place::Loop(id, label) => (loops.entry(id).or_default(), label),
                Place::Rest(label) => (&mut rest, label),
            };
            items.add(label, result.bytes);
        }
        for (table, items) in tables.iter_mut().zip(&folded) {
            table.bytes = table.bytes.saturating_add(items.bytes());
        }
        other.intermediates_bytes = loops.values().map(Items::bytes).fold(rest.bytes(), u64::saturating_add);
        let mut cached = Items::default();
        for op in &other.unit_cache {
            let label = match &op.op_hash {
                Some(hash) => self.functions.get(hash).map_or(GONE, String::as_str),
                None => UNTAGGED,
            };
            cached.add(label.to_owned(), op.bytes);
        }
        let mut loops: Vec<_> = loops.into_iter().map(|(id, items)| (items.bytes(), id, items)).collect();
        loops.sort_by_key(|(bytes, ..)| std::cmp::Reverse(*bytes));
        let loops = loops.into_iter().map(|(bytes, id, items)| {
            json!({ "key": id, "label": self.loops[&id].label, "bytes": bytes, "items": items.list() })
        });
        let answer = json!({
            "intermediates_bytes": other.intermediates_bytes, "loops": loops.collect::<Vec<_>>(),
            "intermediates": rest.list(),
            "unit_cache_bytes": other.unit_cache_bytes, "unit_cache_ops": cached.list(),
            "metadata_bytes": other.metadata_bytes, "telemetry_bytes": other.telemetry_bytes,
            "unused_bytes": other.unused_bytes, "unused_objects": other.unused_objects,
            "git_bytes": other.git_bytes, "overhead_bytes": other.overhead_bytes,
        });
        (folded.into_iter().map(Items::list).collect(), answer)
    }
}
