use super::*;
use arrow_array::Int64Array;
use std::sync::Arc;

/// The fragment's coverage, the probe result and the decision.
type Case<'a> = (Option<(Key, &'a [FileId])>, Option<Loc>, Decision);

#[rustfmt::skip]
fn loc(row: u32) -> Loc { Loc { file: FileId(8), row, n: 1 } }

#[test]
fn per_row_decisions() {
    let (op, kept, old) = (Key([1; 16]), Key([2; 16]), Key([3; 16]));
    let (keys, read, hit) = ([op, kept], [FileId(4), FileId(5)], Decision::Hit(loc(2)));
    #[rustfmt::skip]
    let cases: [Case; 7] = [
        (Some((op, &read)), None, Decision::Covered),
        (Some((kept, &read)), Some(loc(2)), Decision::Covered), // a kept key covers too
        (Some((old, &read)), Some(loc(2)), hit),                // another recipe's coverage
        (Some((op, &read[..1])), None, Decision::New),          // other files read
        (Some((op, &[FileId(4), FileId(6)])), Some(loc(2)), hit),
        (None, Some(loc(2)), hit),
        (None, None, Decision::New),
    ];
    for (coverage, probe, want) in cases {
        assert_eq!(
            per_row(coverage, &read, &keys, probe),
            want,
            "{coverage:?} {probe:?}"
        );
    }
    // A failed row is never a hit: its key never enters the key map.
    let k = |i: u8| Key([10 + i; 16]);
    let run = CellRun {
        fragment: FileId(4),
        column: "y".into(),
        op_key: op,
        offsets: vec![0, 1, 2, 3],
        keys: vec![k(2), k(1), k(3), k(1)],
        failed: vec![2],
        values: Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(2)])),
    };
    let entries = entries(&run, FileId(8));
    assert_eq!(
        entries,
        [(k(1), loc(1)), (k(2), loc(0))],
        "sorted; the first of equal keys"
    );
    let probe = |key| entries.iter().find(|e| e.0 == key).map(|e| e.1);
    assert_eq!(per_row(None, &read, &keys, probe(k(3))), Decision::New);
    assert_eq!(
        per_row(None, &read, &keys, probe(k(2))),
        Decision::Hit(loc(0))
    );
}
