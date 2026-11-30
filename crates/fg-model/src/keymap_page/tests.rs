use super::*;
use crate::key::Domain;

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
