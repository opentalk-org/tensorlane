use super::*;
use serde_json::Value;

/// The golden lines of one kind (`op`, `cell` or `seed`): its inputs and the whole line.
fn golden(kind: &str) -> Vec<(Value, Value)> {
    let lines = include_str!("testdata/keys.jsonl").lines();
    let lines = lines.map(|l| serde_json::from_str::<Value>(l).unwrap());
    lines
        .filter_map(|l| Some((l.get(kind)?.clone(), l)))
        .collect()
}

fn hex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn key(v: &Value) -> Key {
    v.as_str().unwrap().parse().unwrap()
}

#[test]
fn keys_match_golden_vectors_shared_with_python() {
    let (ops, cells) = (golden("op"), golden("cell"));
    assert_eq!((ops.len(), cells.len()), (4, 4));
    let op = |i: &Value| op_key(&hex(&i["code"]), &hex(&i["lock"]), &hex(&i["shape"]));
    for (i, line) in &ops {
        assert_eq!(op(i), key(&line["key"]), "{line}");
    }
    for (i, line) in &cells {
        let args = Vec::from_iter(i["args"].as_array().unwrap().iter().map(key));
        assert_eq!(
            cell_key(&key(&i["op_key"]), &hex(&i["constants"]), &args),
            key(&line["key"])
        );
    }
    assert_ne!(op(&ops[0].0), op(&ops[1].0), "the lock enters the key");
}

#[test]
fn seed_derivation_matches_golden_vectors() {
    let seeds = golden("seed");
    assert_eq!(seeds.len(), 5);
    for (i, line) in &seeds {
        assert_eq!(
            seed(&key(&i["key"])),
            line["seed_value"].as_u64().unwrap(),
            "{line}"
        );
    }
    // A row call is seeded by its cell key; a chain by its call key, then each closed link's key;
    // every `count=N` rank by its group's one seed. All are `seed` of a different key.
    let (op, call) = (Key([1; 16]), Key([2; 16]));
    let cell = cell_key(&op, b"", &[Key([3; 16])]);
    let links = [call, Key([4; 16]), Key([5; 16])].map(|k| seed(&k));
    assert!(links.iter().all(|s| *s != seed(&cell)) && links[0] != links[1]);
    assert_eq!(seed(&cell), seed(&cell), "deterministic");
}
