use super::*;
use crate::ids::Domain;
use arrow_array::Int64Array;

/// Values `10 × offset`, null where failed; key bytes equal to the offset.
fn run(offsets: &[u32], failed: &[u32]) -> CellRun {
    let value = |o: &u32| (!failed.contains(o)).then_some(10 * *o as i64);
    CellRun {
        fragment: FileId(16),
        column: "y".into(),
        op_key: Key([9; 16]),
        recipe: Key([3; 16]),
        offsets: offsets.to_vec(),
        keys: offsets.iter().map(|&o| Key([o as u8; 16])).collect(),
        failed: failed.to_vec(),
        values: Arc::new(offsets.iter().map(value).collect::<Int64Array>()),
        value_meta: HashMap::from([("fg".into(), "record:m:T".into())]),
    }
}

fn meta(batch: &RecordBatch) -> String {
    batch.schema().metadata()[CELLRUN_META].clone()
}

#[test]
fn cell_run_round_trip() {
    let r = run(&[0, 1, 2, 5, 6, 9], &[5]);
    assert_eq!(r.ranges(), [0..3, 5..7, 9..10]);
    let batch = r.to_batch().unwrap();
    let ranges = r#""ranges":[[0,3],[5,7],[9,10]]"#;
    let (op, recipe) = ("09".repeat(16), "03".repeat(16));
    let golden = format!(r#"{{"fragment":16,"op_key":"{op}","recipe":"{recipe}","column":"y",{ranges}}}"#);
    assert_eq!(meta(&batch), golden);
    let schema = batch.schema();
    let names = schema.fields().iter().map(|f| f.name());
    assert!(names.eq([KEY_COLUMN, "y", FAILED_COLUMN]));
    assert_eq!(CellRun::from_batch(&batch).unwrap(), r);
    assert!(CellRun::from_batch(&batch.slice(0, 5)).is_err());
    let mut keys = run(&[1, 2], &[]);
    keys.keys.pop();
    let bad = [run(&[1, 1], &[]), run(&[2, 1], &[]), run(&[1, 2], &[3]), keys];
    for bad in bad {
        assert!(bad.to_batch().is_err(), "{:?}", (bad.offsets, bad.failed));
    }
}

#[test]
fn dense_run_stores_no_offsets() {
    let dense = run(&(0..1000).collect::<Vec<_>>(), &[]);
    assert_eq!(dense.ranges().len(), 1);
    assert!(meta(&dense.to_batch().unwrap()).ends_with(r#""ranges":[[0,1000]]}"#));
}

/// `n` pseudo-random keys.
fn keys(from: u64, n: u64) -> std::collections::BTreeSet<Key> {
    let key = |i: u64| Key::derive(Domain::Id, &[&i.to_le_bytes()]);
    (from..from + n).map(key).collect()
}

fn at(run: &[u8], r: Range<u64>) -> &[u8] {
    &run[r.start as usize..r.end as usize]
}

/// Encodes `n` entries whose payload fields come from their key's bytes, checks every page,
/// fence and Bloom bit, and returns the Bloom's false positives among `n` other keys.
fn round_trip<P: Payload + PartialEq + std::fmt::Debug>(n: u64) -> usize {
    let entry = |k: Key| (k, P::get(&[k.0, k.0].concat()));
    let entries: Vec<_> = keys(0, n).into_iter().map(entry).collect();
    let run = encode(&entries).unwrap();
    let f = Footer::decode::<P>(&run).unwrap();
    assert!(Footer::decode::<P>(&run[run.len() - TRAILER..]).is_err());
    let pages = entries.chunks(PAGE / (WIDTH + P::WIDTH));
    assert_eq!((f.count, f.fences.len()), (n, pages.len()));
    for (i, page) in pages.enumerate() {
        let decoded = decode_page::<P>(at(&run, f.page(i))).unwrap();
        assert_eq!((f.fences[i], &decoded[..]), (page[0].0, page));
    }
    assert!(encode(&[entries[1], entries[0]]).is_err(), "sorted, unique");
    let has = |k: &Key| bloom_has(at(&run, f.bloom_block(k)), k);
    assert!(entries.iter().all(|(k, _)| has(k)));
    keys(1 << 40, n).iter().filter(|k| has(k)).count()
}

#[test]
fn page_and_footer_round_trip() {
    assert_eq!((Row::WIDTH, Loc::WIDTH, Span::WIDTH), (12, 16, 24));
    round_trip::<Row>(3000); // `_id`, `index=` and join spill runs
    round_trip::<Loc>(3000); // cell cache
    round_trip::<Span>(3000); // blob hash
    let empty = encode::<Loc>(&[]).unwrap();
    assert_eq!(Footer::decode::<Loc>(&empty).unwrap().count, 0);
    assert!(Footer::decode::<Span>(&empty).is_err(), "width");
}

#[test]
fn bloom_has_no_false_negatives() {
    let false_positives = round_trip::<Row>(100_000);
    assert!(false_positives < 5_000, "{false_positives}");
}
