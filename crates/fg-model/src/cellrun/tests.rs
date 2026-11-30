use super::*;
use arrow_array::Int64Array;

/// Values `10 × offset`, null where failed; key bytes equal to the offset.
fn run(offsets: &[u32], failed: &[u32]) -> CellRun {
    let value = |o: &u32| (!failed.contains(o)).then_some(10 * *o as i64);
    CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: Key([9; 16]),
        offsets: offsets.to_vec(),
        keys: offsets.iter().map(|&o| Key([o as u8; 16])).collect(),
        failed: failed.to_vec(),
        values: Arc::new(offsets.iter().map(value).collect::<Int64Array>()),
    }
}

#[test]
fn cell_run_round_trip() {
    let r = run(&[0, 1, 2, 5, 6, 9], &[5]);
    assert_eq!(r.ranges(), [0..3, 5..7, 9..10]);
    let (header, batch) = r.encode().unwrap();
    let golden = include_str!("testdata/header.hex").split_whitespace();
    let golden: Vec<u8> = golden.map(|b| u8::from_str_radix(b, 16).unwrap()).collect();
    assert_eq!(header, golden);
    let schema = batch.schema();
    assert_eq!(schema.field(0).name(), KEY_COLUMN);
    assert_eq!(CellRun::decode(&header, &batch).unwrap(), r);
    let truncated = &header[..header.len() - 1];
    assert!(CellRun::decode(truncated, &batch).is_err());
    let mut short = run(&[1, 2], &[]);
    short.keys.pop();
    for bad in [
        run(&[1, 1], &[]),
        run(&[2, 1], &[]),
        run(&[1, 2], &[3]),
        short,
    ] {
        assert!(bad.encode().is_err(), "{:?}", (bad.offsets, bad.failed));
    }
}

#[test]
fn dense_run_stores_no_offsets() {
    let dense = run(&(0..1000).collect::<Vec<_>>(), &[]);
    assert_eq!(dense.ranges().len(), 1);
    let one = run(&[7], &[]).encode().unwrap().0;
    let dense = dense.encode().unwrap().0;
    assert_eq!(dense.len() - one.len(), 999 / 8, "only the bitmap grows");
}
