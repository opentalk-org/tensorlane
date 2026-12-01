use super::*;
use crate::decide::{self, Decision, Stored};
use fg_model::record::ChainStatus::{self, *};
use fg_model::{ids::PosRange, part::ReadSpan};

const OP: Key = Key([7; 16]);
const CALL: Key = Key([1; 16]);

fn p(x: i64) -> Pos {
    Pos(vec![x])
}

/// A chain whose link k reads producer 0 over `lo..=hi` (and its end), with checkpoint k; keys are
/// derived as the node derives them.
fn links(spans: &[(i64, i64, bool)]) -> Vec<LinkRecord> {
    let mut prev = CALL;
    let mut out = vec![];
    for (k, &(lo, hi, end)) in spans.iter().enumerate() {
        let reads = vec![ReadSpan { producer: 0, lo: Some(p(lo)), hi: Some(p(hi)), end }];
        let (state, input_digest) = (format!("{k:02x}").repeat(32), Key([k as u8 + 20; 16]));
        let key = link_key(&OP, &prev, &input_digest);
        let (k, prev_state) = (k as u64, std::mem::replace(&mut prev, state_digest(Some(&state))));
        out.push(LinkRecord {
            call_key: CALL,
            k,
            key,
            prev_state,
            state: Some(state),
            state_at: None,
            input_digest,
            read_version: 1,
            reads,
            rows: vec![],
        });
    }
    out
}

fn decide(status: ChainStatus, spans: &[(i64, i64, bool)], at: Option<i64>, limit: bool) -> Decision {
    let changes: Vec<Change> =
        at.map(|x| Change { producer: 0, at: p(x), deleted: false }).into_iter().collect();
    decide::chain(Some(Stored { status, links: &links(spans) }), &changes, limit, false)
}

#[test]
fn first_missing_link_decision() {
    let three = [(0, 9, false), (10, 19, false), (20, 29, true)];
    assert_eq!(decide(Returned, &three, None, false), Decision::Hit, "rerun on the same input");
    assert_eq!(decide(Returned, &three, Some(30), false), Decision::From(2), "append");
    assert_eq!(decide(Returned, &three, None, true), Decision::From(2), "a full run over a sample");
    let stored = links(&three);
    let stored = Some(Stored { status: Returned, links: &stored });
    assert_eq!(decide::chain(stored, &[], false, true), Decision::From(0), "refresh=");
    assert_eq!(decide::chain(None, &[], false, false), Decision::From(0), "code change: no chain");
    let passes = [(0, 9, false), (10, 29, true), (0, 29, true)];
    assert_eq!(decide(Returned, &passes, Some(30), false), Decision::From(1), "grown multi-pass input");
    let early = [(0, 9, false), (10, 19, false)];
    assert_eq!(decide(Returned, &early, Some(30), false), Decision::Hit, "stopped reading early");
    assert_eq!(decide(Returned, &[(0, 29, true)], Some(5), false), Decision::From(0), "no resume=");
}

#[test]
fn killed_call_restarts_after_its_last_committed_link() {
    let two = [(0, 9, false), (10, 19, false)];
    assert_eq!(decide(Open, &two, None, false), Decision::From(2));
    assert_eq!(decide(Failed, &two, None, false), Decision::From(2));
    assert_eq!(decide(Open, &[], None, false), Decision::From(0));
}

#[test]
fn insert_misses_the_link_that_read_its_position() {
    let three = [(0, 9, false), (10, 19, false), (20, 29, true)];
    for (at, j) in [(0, 0), (9, 0), (10, 1), (15, 1), (29, 2)] {
        assert_eq!(decide(Returned, &three, Some(at), false), Decision::From(j), "change at {at}");
    }
    let between = vec![Change { producer: 0, at: Pos(vec![9, 5]), deleted: false }];
    assert_eq!(missed(&links(&three), &between, false), [false, true, false]);
    let other = vec![Change { producer: 1, at: p(0), deleted: false }];
    assert_eq!(first_missing(&links(&three), &other, false), None, "a producer no link read");
}

#[test]
fn a_delete_misses_only_the_link_that_read_the_row() {
    // A `by=` bucket reads every third row: a deleted row between its links is another bucket's.
    let bucket = links(&[(0, 0, false), (3, 3, false), (6, 6, true)]);
    let change = |x: i64, deleted| vec![Change { producer: 0, at: p(x), deleted }];
    assert_eq!(first_missing(&bucket, &change(4, true), false), None, "another bucket's row");
    assert_eq!(first_missing(&bucket, &change(3, true), false), Some(1), "its own row");
    assert_eq!(
        first_missing(&bucket, &change(4, false), false),
        Some(2),
        "a row inserted there is read next"
    );
}

#[test]
fn f4_finds_deleted_and_rekeyed_parents() {
    let (k, rekeyed) = (Key([3; 16]), Key([4; 16]));
    let parents = [(p(1), k, None), (p(2), k, Some(rekeyed)), (p(3), k, Some(k))];
    let voids = crate::voids::parents(parents.iter().map(|(p, old, new)| (p, old, new.as_ref())));
    assert_eq!(voids, [PosRange::children(p(1)), PosRange::children(p(2))], "relabelled p3 keeps its rows");
}

#[test]
fn early_cutoff_rekeys_from_state_digests() {
    let stored = links(&[(0, 9, false), (10, 19, false), (20, 29, true)]);
    let same = state_digest(stored[1].state.as_deref());
    let missed = [false, true, false];
    assert_eq!(resume(&OP, &stored, 1, same, &missed, true), 3, "equal state: link 2 hits");
    assert_eq!(resume(&OP, &stored, 1, Key([9; 16]), &missed, true), 2, "other state: link 2 misses");
    assert_eq!(resume(&OP, &stored, 1, same, &missed, false), 2, "by= never cuts off");
    assert_eq!(resume(&OP, &stored, 1, same, &[false, true, true], true), 2, "link 2's input changed");
    assert_eq!(resume(&OP, &stored, 0, state_digest(stored[0].state.as_deref()), &missed, true), 1);
}

#[test]
fn link_keys_and_input_digests() {
    let (a, b) = (Key([1; 16]), Key([2; 16]));
    let keys = [link_key(&a, &a, &a), link_key(&b, &a, &a), link_key(&a, &b, &a), link_key(&a, &a, &b)];
    assert!(keys.iter().enumerate().all(|(i, k)| !keys[..i].contains(k)), "each part enters the key");
    assert_eq!(state_digest(Some(&"ab".repeat(32))), Key([0xab; 16]));
    assert_eq!(state_digest(None), Key::derive(Domain::Link, &[b"none"]));
    let digest = |rows: &[(u32, Key, &[Key])], end: Option<(u32, i64)>, limit| {
        let mut d = InputDigest::default();
        rows.iter().for_each(|(producer, stamp, cells)| d.row(*producer, stamp, cells));
        let before = d.running();
        end.inspect(|(producer, x)| d.end(*producer, &p(*x)));
        assert!(rows.is_empty() || before != InputDigest::default().running(), "running digest moves");
        d.finish(limit)
    };
    let base = digest(&[(0, a, &[b]), (1, b, &[])], None, None);
    let differ = [
        digest(&[(1, b, &[]), (0, a, &[b])], None, None),
        digest(&[(0, a, &[b]), (0, b, &[])], None, None),
        digest(&[(0, a, &[]), (1, b, &[])], None, None),
        digest(&[(0, a, &[b]), (1, b, &[])], Some((0, 9)), None),
        digest(&[(0, a, &[b]), (1, b, &[])], Some((0, 9)), Some(5)),
    ];
    assert!(differ.iter().enumerate().all(|(i, d)| *d != base && !differ[..i].contains(d)));
    assert_eq!(digest(&[(0, a, &[b]), (1, b, &[])], None, Some(5)), base, "limit enters only with an end");
}
