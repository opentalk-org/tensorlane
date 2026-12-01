use super::*;
use serde_json::Value;

/// The golden lines of one kind (`op`, `cell` or `seed`): its inputs and the whole line.
fn golden(kind: &str) -> Vec<(Value, Value)> {
    let lines = include_str!("testdata/keys.jsonl").lines();
    let lines = lines.map(|l| serde_json::from_str::<Value>(l).unwrap());
    lines.filter_map(|l| Some((l.get(kind)?.clone(), l))).collect()
}

fn hex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn key(v: &Value) -> Key {
    v.as_str().unwrap().parse().unwrap()
}

#[test]
fn keys_match_golden_vectors_shared_with_python() {
    let (ops, cells) = (golden("op"), golden("cell"));
    assert_eq!((ops.len(), cells.len()), (5, 4)); // the 5th: a shape with an explicit name=
    let op = |i: &Value| op_key(&hex(&i["code"]), &hex(&i["lock"]), &hex(&i["shape"]));
    for (i, line) in &ops {
        assert_eq!(op(i), key(&line["key"]), "{line}");
    }
    for (i, line) in &cells {
        let args = Vec::from_iter(i["args"].as_array().unwrap().iter().map(key));
        assert_eq!(cell_key(&key(&i["op_key"]), &hex(&i["constants"]), &args), key(&line["key"]));
    }
    assert_ne!(op(&ops[0].0), op(&ops[1].0), "the lock enters the key");
}

/// Each golden argument column, as IPC streams in several encodings and chunkings, keys to the same
/// vector; so does each batch's column sliced past its first row. A blob cell keys by hash and name, not `at`.
#[test]
fn value_keys_ignore_encoding_layout_and_chunking() {
    let values = [golden("value"), golden("blob")].concat();
    assert!(values.len() >= 9, "{}", values.len());
    for (v, line) in &values {
        let want = Vec::from_iter(line["keys"].as_array().unwrap().iter().map(key));
        for ipc in v["ipc"].as_array().unwrap() {
            let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(hex(ipc)), None);
            let reader = reader.unwrap();
            let (mut got, mut at) = (vec![], 0);
            for col in reader.map(|b| b.unwrap().column(0).clone()) {
                let sliced = value_keys(&col.slice(1, col.len() - 1)).unwrap();
                assert_eq!(sliced, want[at + 1..at + col.len()], "{line}");
                (got, at) = ([got, value_keys(&col).unwrap()].concat(), at + col.len());
            }
            assert_eq!(got, want, "{line}");
        }
    }
}

#[test]
fn seed_derivation_matches_golden_vectors() {
    let seeds = golden("seed");
    assert_eq!(seeds.len(), 5);
    for (i, line) in &seeds {
        assert_eq!(seed(&key(&i["key"])), line["seed_value"].as_u64().unwrap(), "{line}");
    }
    // A row call is seeded by its cell key; a chain by its call key, then each closed link's key;
    // every `count=N` rank by its group's one seed. All are `seed` of a different key.
    let (op, call) = (Key([1; 16]), Key([2; 16]));
    let cell = cell_key(&op, b"", &[Key([3; 16])]);
    let links = [call, Key([4; 16]), Key([5; 16])].map(|k| seed(&k));
    assert!(links.iter().all(|s| *s != seed(&cell)) && links[0] != links[1]);
    assert_eq!(seed(&cell), seed(&cell), "deterministic");
}

/// Each `derive` golden line (computed by Python's `walker.derive`) names its function and args.
#[test]
fn derived_keys_match_golden_vectors() {
    let derived = golden("derive");
    assert_eq!(derived.len(), 12);
    for (i, line) in &derived {
        let a: Vec<&str> = i["args"].as_array().unwrap().iter().map(|a| a.as_str().unwrap()).collect();
        let n = |s: &str| s.parse::<u64>().unwrap();
        let got = match i["fn"].as_str().unwrap() {
            "recipe" => recipe_key(&a[0].parse().unwrap(), &hex(&i["args"][1]), &[]),
            "stream" => stream_key(TableId(n(a[0])), Some(a[1]).filter(|c| !c.is_empty())),
            "recipe_at" => recipe_at(a[0].parse().unwrap(), &[a[1].parse().unwrap()]),
            "stream_at" => stream_key_at(TableId(n(a[0])), Some(a[1]).filter(|c| !c.is_empty()), n(a[2])),
            "bucket" => bucket_key(&a[0].parse().unwrap(), n(a[1]) as u32),
            "group" => group_key(&a[0].parse().unwrap(), n(a[1]) as u32),
            "row_stamp" => row_stamp(a[0].parse().unwrap(), n(a[1])),
            "child_stamp" => child_stamp(&a[0].parse().unwrap(), n(a[1])),
            "yield_stamp" => yield_stamp(&a[0].parse().unwrap(), &a[1].parse::<Key>().unwrap().0, n(a[2])),
            "id" => id_hash(a[0]),
            _ => {
                let ids: arrow_array::ArrayRef =
                    std::sync::Arc::new(arrow_array::StringArray::from(vec!["a", "b"]));
                let x: arrow_array::ArrayRef =
                    std::sync::Arc::new(arrow_array::Int64Array::from(vec![Some(1), None]));
                literal_digest(&RecordBatch::try_from_iter([("x", x), ("_id", ids)]).unwrap()).unwrap()
            }
        };
        assert_eq!(got, key(&line["key"]), "{line}");
    }
}

/// A recipe is the op, its constants and which columns it binds where: `f(t.x)` and `f(t.y)`, or
/// `f(a=t.x, b=t.y)` and `f(a=t.y, b=t.x)`, are different recipes; cell keys never see the names.
#[test]
fn recipe_keys_cover_the_argument_binding() {
    use crate::ir::Param;
    let col = |c: &str| Param::Column { column: c.into(), fields: vec![] };
    let (op, constants) = (Key([1; 16]), [4u8, 5]);
    let key = |params: &[Param]| recipe_key(&op, &constants, &binding(params));
    let x = key(&[col("x")]);
    assert_ne!(x, key(&[col("y")]));
    assert_ne!(key(&[col("x"), col("y")]), key(&[col("y"), col("x")]));
    let field = Param::Column { column: "x".into(), fields: vec!["a".into()] };
    assert_ne!(x, key(&[field]));
    assert_eq!(key(&[]), recipe_key(&op, &constants, &[]), "no binding: the golden recipe key");
}

#[test]
fn a_long_column_keys_in_parallel_parts_as_row_by_row() {
    let col = arrow_array::Int64Array::from_iter_values(0..200_000);
    let keys = value_keys(&col).unwrap();
    assert_eq!(keys.len(), 200_000);
    for r in [0, 65_535, 65_536, 131_072, 199_999] {
        assert_eq!(keys[r], value_keys(&col.slice(r, 1)).unwrap()[0], "row {r}, across part ends too");
    }
}
