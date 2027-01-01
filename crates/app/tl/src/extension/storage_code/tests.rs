use tl_engine::StorageCachedOp;
use tl_graph::iteration;
use tl_lang::Frontend;
use tl_source::{InMemoryVfs, Vfs};
use tl_types::TargetKey;

use super::*;

const OPS: &str = "from typing import Iterator
def double(x: int) -> int: return x * 2
def inc(x: int) -> int: return x + 1
def total(items: Iterator[int]) -> int: return sum(items)
";

/// `inc(double(..))` has a result without a name, and so has each iteration of the loop.
const FLOW: &str = "from \"ops.py\" import double, inc, total
let start = [5]
let (last, first) = loop(max_iters = 6) until last.value >= 20 {
  let state = [...start, ...next_val]
  let last = total(state.value group all)
  let next_val = double(last.value)
  let doubles = [...start, ...next_val, ...state]
  let first = inc(next_val.value) extend { more = double(first.value) }
  return (last, first)
}
let after = inc(double(last.value))
let left = inc(inc(start.value))
let right = double(inc(start.value))
";

/// Two endless loops with the same condition. All iterations of a loop after its first are the same, as the next one
/// reads nothing of `current`.
const STEADY: &str = "from \"ops.py\" import double, inc, total
let start = [5]
let other = [6]
let one = loop until current.value >= 20 {
  let state = [...start, ...next_val]
  let current = total(state.value group all)
  let next_val = inc(start.value)
  return current
}
let two = loop until current.value >= 20 {
  let state = [...other, ...next_val]
  let current = total(state.value group all)
  let next_val = double(other.value)
  return current
}
";

fn compiled() -> (Compilation, InMemoryVfs) {
    compile(FLOW)
}

fn compile(flow: &str) -> (Compilation, InMemoryVfs) {
    let mut view = InMemoryVfs::default();
    view.add("ops.py", OPS);
    view.add("a.tlane", flow);
    (Frontend::new(tl_sql::validate_view).compile(&view).unwrap(), view)
}

fn stored(name: &str, code: &Compilation) -> StoredTable {
    let key = format!("a.tlane:{name}");
    StoredTable {
        target: TargetKey::from(code.names.tables[&key].row.target()),
        names: vec![key],
        columns: Vec::new(),
        in_code: true,
        source: false,
        imported: false,
        evicted: false,
        droppable: false,
        bytes: 1000,
        shared_bytes: 0,
        free_bytes: 0,
        versions: Vec::new(),
    }
}

fn result(node: &OpNode, bytes: u64) -> StorageIntermediate {
    let (node, op_hash) = (node.id.clone(), Some(node.op_hash.clone()));
    StorageIntermediate { node, op_hash, loop_node: None, bytes }
}

/// The unnamed operation that calls `function` with the row of the table `from`.
fn call<'a>(code: &'a Compilation, function: &str, from: &str) -> &'a OpNode {
    let from = &code.names.tables[&format!("a.tlane:{from}")].row;
    let named: Vec<_> = code.names.tables.values().map(|table| &table.row.node).collect();
    let reads = |node: &&OpNode| {
        let input = |input: &tl_graph::InputRef| input.node == from.node && input.port == from.port;
        super::function(node) == function && !named.contains(&&node.id) && node.inputs.values().any(input)
    };
    code.graph.nodes.values().find(reads).unwrap()
}

#[test]
fn results_without_a_name_go_to_the_code_that_makes_them() {
    let (code, view) = compiled();
    let looped = code.graph.nodes.values().find(|node| matches!(node.kind, OpKind::Loop { .. })).unwrap();
    let (mut intermediates, mut previous) = (Vec::new(), None);
    for _ in 0..3 {
        let next = iteration(looped, previous.as_ref()).unwrap();
        intermediates.extend(next.nodes.values().map(|node| result(node, 10)));
        intermediates.extend(next.until.as_ref().map(|until| result(until, 1)));
        previous = Some(next);
    }
    intermediates.push(StorageIntermediate { loop_node: Some(looped.id.clone()), ..result(looped, 5) });
    intermediates.push(result(call(&code, "double", "last"), 100));
    intermediates.push(result(call(&code, "inc", "start"), 40));
    let gone = tl_graph::LineageId("gone".into());
    intermediates.push(StorageIntermediate { node: gone, op_hash: None, loop_node: None, bytes: 7 });
    let nodes = intermediates.iter().map(|result| result.node.clone()).collect();
    let known = StorageCode::new(&code, &|file| view.text(file), &nodes);
    let sum = intermediates.iter().map(|result| result.bytes).sum();
    let double = call(&code, "double", "last").op_hash.clone();
    let cached = |op_hash, bytes| StorageCachedOp { op_hash, bytes };
    let mut other = StorageOther {
        intermediates_bytes: sum,
        unit_cache_bytes: 60,
        metadata_bytes: 3,
        unused_bytes: 8,
        unused_objects: 2,
        intermediates,
        unit_cache: vec![cached(None, 30), cached(Some(double), 20), cached(Some("gone".into()), 10)],
        ..StorageOther::default()
    };
    let mut tables: Vec<_> =
        ["start", "last", "first", "after", "left", "right"].map(|name| stored(name, &code)).into();
    let before = other.total() + tables.iter().map(|table| table.bytes).sum::<u64>();
    let (parts, answer) = known.attribute(&mut tables, &mut other);
    assert_eq!(other.total() + tables.iter().map(|table| table.bytes).sum::<u64>(), before);

    // One table uses `double(last.value)`, and two use `inc(start.value)`.
    let item =
        |label: &str, count: u64, bytes: u64| json!({ "label": label, "count": count, "bytes": bytes });
    assert_eq!(parts[3], [item("double", 1, 100)]);
    assert!(parts.iter().enumerate().all(|(i, parts)| i == 3 || parts.is_empty()), "{parts:?}");
    assert_eq!(tables[3].bytes, 1100);
    assert_eq!(answer["intermediates"], json!([item("inc", 1, 40), item(UNKNOWN, 1, 7)]));
    assert_eq!((&answer["unused_bytes"], &answer["unused_objects"]), (&json!(8), &json!(2)));

    // One entry for each variable, whatever the number of iterations. `first` has a column of another operation.
    let [entry] = answer["loops"].as_array().unwrap().as_slice() else { panic!("{answer}") };
    assert_eq!((&entry["key"], &entry["label"]), (&json!(looped.id), &json!("Loop (last, first)")));
    let mut items: Vec<_> = entry["items"].as_array().unwrap().clone();
    assert!(items.is_sorted_by_key(|item| std::cmp::Reverse(item["bytes"].as_u64())), "{items:?}");
    items.sort_by_key(|item| item["label"].to_string());
    let of_body = ["double", "doubles", "inc", "last", "next_val", "state"].map(|label| item(label, 3, 30));
    let [double, doubles, inc, last, next, state] = of_body;
    assert_eq!(
        items,
        [item(CHECKPOINTS, 1, 5), double, doubles, inc, last, next, state, item("until", 3, 3)]
    );
    assert_eq!(answer["intermediates_bytes"], json!(entry["bytes"].as_u64().unwrap() + 47));
    assert_eq!(
        answer["unit_cache_ops"],
        json!([item(UNTAGGED, 1, 30), item("double", 1, 20), item(GONE, 1, 10)])
    );
}

#[test]
fn without_code_every_byte_still_counts() {
    let (code, _) = compiled();
    let double = call(&code, "double", "last");
    let mut other = StorageOther {
        intermediates_bytes: 100,
        unit_cache_bytes: 20,
        intermediates: vec![result(double, 100)],
        unit_cache: vec![StorageCachedOp { op_hash: Some(double.op_hash.clone()), bytes: 20 }],
        ..StorageOther::default()
    };
    let mut tables = vec![stored("after", &code)];
    let (parts, answer) = StorageCode::default().attribute(&mut tables, &mut other);
    assert_eq!((tables[0].bytes, other.total(), parts[0].len()), (1000, 120, 0));
    assert_eq!(answer["loops"], json!([]));
    assert_eq!(answer["intermediates"], json!([{ "label": UNKNOWN, "count": 1, "bytes": 100 }]));
    assert_eq!(answer["unit_cache_ops"], json!([{ "label": GONE, "count": 1, "bytes": 20 }]));
}

#[test]
fn iterations_that_no_longer_differ_end_the_replay() {
    let (code, view) = compile(STEADY);
    let (mut intermediates, mut conditions) = (Vec::new(), Set::new());
    for name in ["one", "two"] {
        let looped = &code.graph.nodes[&code.names.tables[&format!("a.tlane:{name}")].row.node];
        assert!(matches!(looped.kind, OpKind::Loop { max_iters: None, .. }));
        let first = iteration(looped, None).unwrap();
        let second = iteration(looped, Some(&first)).unwrap();
        let third = iteration(looped, Some(&second)).unwrap();
        assert!(!third.nodes.is_empty() && third.nodes.keys().eq(second.nodes.keys()), "{third:?}");
        for round in [&first, &second] {
            let until = round.until.as_ref().unwrap();
            conditions.insert(until.op_hash.clone());
            intermediates.extend(round.nodes.values().map(|node| result(node, 10)));
            intermediates.push(result(until, 1));
        }
    }
    assert_eq!(conditions.len(), 1, "their hash does not tell the loops apart");
    let nodes = intermediates.iter().map(|result| result.node.clone()).collect();
    let known = StorageCode::new(&code, &|file| view.text(file), &nodes);
    let mut other = StorageOther { intermediates, ..StorageOther::default() };
    let (_, answer) = known.attribute(&mut [], &mut other);
    let loops = answer["loops"].as_array().unwrap();
    let mut labels: Vec<_> = loops.iter().map(|entry| entry["label"].as_str().unwrap()).collect();
    labels.sort_unstable();
    assert_eq!(labels, ["Loop (one)", "Loop (two)"]);
    for entry in loops {
        let until = json!({ "label": "until", "count": 2, "bytes": 2 });
        assert!(entry["items"].as_array().unwrap().contains(&until), "{entry}");
    }
}
