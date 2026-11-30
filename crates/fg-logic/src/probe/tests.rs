use super::*;
use fg_model::{ids::FileId, key::Domain, keymap_page::Loc};
use std::{cell::RefCell, collections::BTreeMap};

thread_local!(static READS: RefCell<Vec<Range<u64>>> = const { RefCell::new(vec![]) });
#[rustfmt::skip]
fn key(i: u64) -> Key { Key::derive(Domain::Id, &[&i.to_le_bytes()]) }
#[rustfmt::skip]
fn loc(i: u64) -> Loc { Loc { file: FileId(i), row: i as u32, n: 1 } }

/// A run's bytes and footer.
fn run(entries: &BTreeMap<Key, Loc>) -> (Vec<u8>, Footer) {
    let bytes = fg_model::keymap_page::encode(&Vec::from_iter(entries.clone())).unwrap();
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
    let get = |k: &Key| probe::<Loc>(one, k, |_, r| at(&bytes, r)).unwrap();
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
