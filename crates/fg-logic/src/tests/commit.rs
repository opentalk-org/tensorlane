use super::*;
use arrow_array::Int64Array;
use arrow_schema::Field;
use fg_model::ids::Domain;
use std::{cell::RefCell, collections::BTreeMap, sync::Arc};

/// A `[block, i]` file `(gen, id)`, or the addresses of a re-addressable region.
#[derive(PartialEq, Eq, PartialOrd, Ord, Debug)]
enum D {
    File(u64, u64),
    Cells(&'static str),
}
use D::*;

fn part(deps: Vec<D>, provides: Vec<D>) -> Part<D> {
    Part { deps, provides }
}

fn none(_: &D) -> bool {
    false
}

#[test]
fn closure_takes_longest_satisfied_prefix() {
    let s0 = [
        part(vec![], vec![File(1, 1)]),
        part(vec![File(9, 9)], vec![File(1, 2)]), // never provided: the stream is cut here
        part(vec![], vec![File(1, 3)]),
    ];
    let s1 = [part(vec![File(1, 1)], vec![File(2, 1)]), part(vec![File(1, 2)], vec![File(2, 2)])];
    let s2 = [part(vec![File(2, 1)], vec![]), part(vec![File(2, 2)], vec![])]; // cut by s1's cut
    let s3 = [part(vec![File(3, 1)], vec![])];
    assert_eq!(closure(&[&s0, &s1, &s2, &s3], none), [1, 1, 1, 0]);
    let committed = |d: &D| matches!(d, File(9, 9) | File(3, 1));
    assert_eq!(closure(&[&s0, &s1, &s2, &s3], committed), [3, 2, 2, 1]);
    assert_eq!(closure::<D>(&[&[], &s3], none), [0, 0]);
}

#[test]
fn closure_keeps_cycles() {
    let a = [part(vec![File(2, 1)], vec![File(1, 1)])];
    let b = [part(vec![File(1, 1)], vec![File(2, 1)])];
    assert_eq!(closure(&[&a, &b], none), [1, 1], "a loop commits together");
    let c = [part(vec![File(1, 1), File(9, 9)], vec![File(2, 1)])];
    assert_eq!(closure(&[&a, &c], none), [0, 0], "and is cut together");
}

#[test]
fn d_hop_chain_commits_in_one_round() {
    let hops: Vec<[Part<D>; 1]> = (0..50).map(|k| [part(vec![File(k, 0)], vec![File(k + 1, 0)])]).collect();
    let streams: Vec<&[Part<D>]> = hops.iter().rev().map(|h| &h[..]).collect();
    let root = |d: &D| *d == File(0, 0);
    assert_eq!(closure(&streams, root), [1; 50]);
    assert_eq!(closure(&streams, none), [0; 50]);
}

#[test]
fn readdressable_dep_is_met_by_any_gen_of_the_region() {
    // The consumer read gen 1's cells of `t.y` on f3 live; gen 1 was fenced and gen 2 recomputes.
    let consumer = [part(vec![Cells("t.y@f3")], vec![File(7, 1)])];
    let relet = [part(vec![], vec![Cells("t.y@f3"), File(2, 4)])];
    assert_eq!(closure(&[&consumer, &relet], none), [1, 1]);
    assert_eq!(closure(&[&consumer], none), [0]);
    assert_eq!(closure(&[&consumer], |d| *d == Cells("t.y@f3")), [1], "committed by any gen");
    let fixed = [part(vec![File(1, 4)], vec![])];
    assert_eq!(closure(&[&fixed, &relet], none), [0, 1], "a [block, i] file is met only by itself");
}

/// Sides as `(job, [(id byte, position)])`.
type JoinCase<'a> = (&'a [(JobId, &'a [(u8, i64)])], Vec<Verdict>);

fn p(i: i64) -> Pos {
    Pos(vec![i])
}

fn ids(v: &[(u8, i64)]) -> Vec<(Key, Pos)> {
    v.iter().map(|&(k, i)| (Key([k; 16]), p(i))).collect()
}

#[test]
fn id_merge_join_outcomes() {
    let (a, b, up) = (JobId(1), JobId(2), Verdict::Upsert { old: p(0), new: p(5) });
    let dup = |first, second| Verdict::Fail(Fail::Duplicate { id: Key([1; 16]), first, second });
    let cases: [JoinCase; 5] = [
        (&[(a, &[(1, 0), (1, 1), (2, 2)])], vec![Verdict::Drop(p(1))]), // within a part
        (&[(a, &[(1, 0)]), (a, &[(1, 5)])], vec![dup(p(0), p(5))]),     // same job, two parts
        (&[(b, &[(1, 0)]), (a, &[(1, 5)])], vec![up.clone()]),          // another job's id
        (&[(b, &[(1, 0)]), (a, &[(1, 5)]), (a, &[(1, 7)])], vec![up, dup(p(5), p(7))]),
        (&[(b, &[(1, 0), (3, 1)]), (a, &[(2, 5)])], vec![]),
    ];
    for (sides, want) in cases {
        let owned: Vec<_> = sides.iter().map(|(j, v)| (*j, ids(v))).collect();
        let sides = Vec::from_iter(owned.iter().map(|(job, ids)| Side { job: *job, ids }));
        assert_eq!(join(&sides), want, "{owned:?}");
    }
    let field = |(n, t)| Field::new(n, t, true);
    let schema = |t| Schema::new(Vec::from([("_id", DataType::Utf8), ("x", t)].map(field)));
    let [int, text, null] = [DataType::Int64, DataType::Utf8, DataType::Null].map(schema);
    let widened = types(&[(&int, p(0)), (&null, p(1)), (&int, p(2))]);
    assert_eq!(widened, None, "Null widens");
    let (first, second) = ((DataType::Int64, p(0)), (DataType::Utf8, p(3)));
    let conflict = types(&[(&null, p(9)), (&int, p(0)), (&text, p(3))]);
    assert_eq!(conflict, Some(Fail::Type { column: "x".into(), first, second }));
    // a list of only `[]` (or a struct field only nulls filled) takes the type seen elsewhere
    let list = |t| DataType::new_list(t, true);
    let row = |t| DataType::Struct(vec![Field::new("a", t, true)].into());
    for (a, b) in [(list(DataType::Null), list(DataType::Int64)), (row(DataType::Null), row(DataType::Utf8))]
    {
        let (a, b) = (schema(a), schema(b));
        assert_eq!(types(&[(&a, p(0)), (&b, p(1)), (&a, p(2))]), None, "nested Null widens");
    }
    let mixed = types(&[
        (&schema(list(DataType::Null)), p(0)),
        (&schema(list(DataType::Utf8)), p(1)),
        (&schema(list(DataType::Int64)), p(2)),
    ]);
    assert!(matches!(mixed, Some(Fail::Type { .. })), "{mixed:?}");
}

#[test]
fn emit_dedupe_and_commit_share_one_compare() {
    let part = ids(&[(1, 0), (1, 1), (1, 2), (2, 3), (4, 4), (4, 5), (9, 6)]);
    let coordinator = |ids: &[(Key, Pos)]| join(&[Side { job: JobId(1), ids }]);
    let dropped = [1, 2, 5].map(|i| Verdict::Drop(p(i)));
    assert_eq!(coordinator(&part), dropped);
    let mut node = part.clone();
    dedupe(&mut node);
    assert_eq!(node, ids(&[(1, 0), (2, 3), (4, 4), (9, 6)]));
    assert_eq!(coordinator(&node), []);
}

thread_local!(static READS: RefCell<Vec<Range<u64>>> = const { RefCell::new(vec![]) });
fn key(i: u64) -> Key {
    Key::derive(Domain::Id, &[&i.to_le_bytes()])
}
fn loc(i: u64) -> Loc {
    Loc { file: FileId(i), row: i as u32, n: 1 }
}

/// A run's bytes and footer.
fn run(entries: &BTreeMap<Key, Loc>) -> (Vec<u8>, Footer) {
    let bytes = fg_model::formats::encode(&Vec::from_iter(entries.clone())).unwrap();
    (bytes.clone(), Footer::decode::<Loc>(&bytes).unwrap())
}
/// Bytes `r` of `b`, logging the read.
fn at(b: &[u8], r: Range<u64>) -> Vec<u8> {
    READS.with_borrow_mut(|reads| reads.push(r.clone()));
    b[r.start as usize..r.end as usize].to_vec()
}

#[test]
fn probe_searches_run_pages() {
    let (bytes, f) = run(&(0..3000).map(|i| (key(i), loc(i))).collect());
    let (last, zero, one) = (f.fences.len() - 1, Key([0; 16]), std::slice::from_ref(&f));
    let pages = [f.fences[0], f.fences[3], zero, Key([255; 16])].map(|k| page(&f, &k));
    assert_eq!(pages, [Some(0), Some(3), None, Some(last)]);
    let get = |k: &Key| probe::<Loc, _>(one, k, |_, r| at(&bytes, r)).unwrap();
    assert!(get(&f.fences[3]).is_some());
    assert_eq!(READS.take(), [f.bloom_block(&f.fences[3]), f.page(3)]);
    for i in [0, 1500, 2999] {
        assert_eq!(get(&key(i)), Some(loc(i)));
    }
    assert!((1 << 40..(1 << 40) + 1000).all(|i| get(&key(i)).is_none()));
    assert!(READS.take().len() < 1200, "Bloom misses skip pages");
}

#[test]
fn probe_and_merge_match_btreemap_fuzz() {
    let rnd = |i: u64| u64::from_le_bytes(key(i).0[..8].try_into().unwrap()) >> 1;
    // Runs are newest first, so a key in several runs checks that the newest wins.
    let (mut want, mut runs) = (BTreeMap::new(), vec![]);
    for round in 0..40u64 {
        let entry = |j| (key(rnd(round << 20 | j) % 2000), loc(round << 20 | j));
        let batch = BTreeMap::from_iter((0..rnd(round) % 300).map(entry));
        want.extend(batch.clone());
        runs.insert(0, (run(&batch), batch));
        if round % 8 == 7 {
            let sorted = runs.iter().map(|r| r.1.clone().into_iter());
            let merged = BTreeMap::from_iter(merge(sorted.collect()));
            assert_eq!(merged, want);
            runs = vec![(run(&merged), merged)];
        }
        let footers: Vec<Footer> = runs.iter().map(|r| r.0.1.clone()).collect();
        let get = |i| probe(&footers, &key(i), |r, x| at(&runs[r].0.0, x)).unwrap();
        for i in (0..50).map(|j| rnd(1 << 40 | round << 8 | j) % 2100) {
            assert_eq!(get(i), want.get(&key(i)).copied(), "{i}");
        }
    }
}

/// The fragment's coverage, the probe result and the decision.
type RowCase<'a> = (Option<(Key, &'a [FileId])>, Option<Loc>, Decision);

fn cell(row: u32) -> Loc {
    Loc { file: FileId(8), row, n: 1 }
}

#[test]
fn per_row_decisions() {
    let (op, kept, old) = (Key([1; 16]), Key([2; 16]), Key([3; 16]));
    let (keys, read, hit) = ([op, kept], [FileId(4), FileId(5)], Decision::Hit(cell(2)));
    let cases: [RowCase; 7] = [
        (Some((op, &read)), None, Decision::Covered),
        (Some((kept, &read)), Some(cell(2)), Decision::Covered), // a kept key covers too
        (Some((old, &read)), Some(cell(2)), hit),                // another recipe's coverage
        (Some((op, &read[..1])), None, Decision::New),           // other files read
        (Some((op, &[FileId(4), FileId(6)])), Some(cell(2)), hit),
        (None, Some(cell(2)), hit),
        (None, None, Decision::New),
    ];
    for (coverage, probe, want) in cases {
        assert_eq!(per_row(coverage, &read, &keys, probe), want, "{coverage:?} {probe:?}");
    }
    // A failed row is never a hit: its key never enters the key map.
    let k = |i: u8| Key([10 + i; 16]);
    let run = CellRun {
        fragment: FileId(4),
        column: "y".into(),
        op_key: op,
        recipe: Default::default(),
        offsets: vec![0, 1, 2, 3],
        keys: vec![k(2), k(1), k(3), k(1)],
        failed: vec![2],
        values: Arc::new(Int64Array::from(vec![Some(1), Some(2), None, Some(2)])),
        value_meta: Default::default(),
    };
    let (entries, v) =
        (entries(&run, FileId(8)).unwrap(), crate::keys::value_keys(run.values.as_ref()).unwrap());
    let at = |row: u32, value| CellLoc { at: cell(row), value };
    assert_eq!(entries, [(k(1), at(1, v[1])), (k(2), at(0, v[0]))], "sorted; the first of equal keys");
    let probe = |key| entries.iter().find(|e| e.0 == key).map(|e| e.1.at);
    assert_eq!(per_row(None, &read, &keys, probe(k(3))), Decision::New);
    assert_eq!(per_row(None, &read, &keys, probe(k(2))), Decision::Hit(cell(0)));
}
