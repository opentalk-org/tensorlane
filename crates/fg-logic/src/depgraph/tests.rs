use super::*;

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
    let s1 = [
        part(vec![File(1, 1)], vec![File(2, 1)]),
        part(vec![File(1, 2)], vec![File(2, 2)]),
    ];
    let s2 = [
        part(vec![File(2, 1)], vec![]),
        part(vec![File(2, 2)], vec![]),
    ]; // cut by s1's cut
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
    let hops: Vec<[Part<D>; 1]> = (0..50)
        .map(|k| [part(vec![File(k, 0)], vec![File(k + 1, 0)])])
        .collect();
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
    assert_eq!(
        closure(&[&consumer], |d| *d == Cells("t.y@f3")),
        [1],
        "committed by any gen"
    );
    let fixed = [part(vec![File(1, 4)], vec![])];
    assert_eq!(
        closure(&[&fixed, &relet], none),
        [0, 1],
        "a [block, i] file is met only by itself"
    );
}
