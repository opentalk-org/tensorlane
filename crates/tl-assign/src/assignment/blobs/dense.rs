//! Owner-side planning of dense packed reads for joined workers.
use tl_pack::{Location, PART_BYTES};

type Run = (Location, u64, Vec<(u32, u64)>);

/// Merge only extents that abut exactly inside one physical generation,
/// up to one transfer part. A signed range never covers an unrequested sibling.
pub(super) fn abutting(mut extents: Vec<(u32, Location)>) -> Vec<Run> {
    extents.sort_by(|a, b| (&a.1.key, a.1.offset).cmp(&(&b.1.key, b.1.offset)));
    let mut runs: Vec<Run> = Vec::new();
    for (i, loc) in extents {
        let end = loc.offset + loc.len;
        if let Some((first, until, members)) = runs.last_mut()
            && (&first.key, &first.etag, first.generation) == (&loc.key, &loc.etag, loc.generation)
            && loc.offset == *until
            && end - first.offset <= PART_BYTES
        {
            members.push((i, loc.offset - first.offset));
            *until = end;
            continue;
        }
        runs.push((loc, end, vec![(i, 0)]));
    }
    runs
}

#[cfg(test)]
#[test]
fn dense_runs_never_span_a_gap_or_generation() {
    let at = |key: &str, generation: u64, offset: u64| Location {
        key: key.into(),
        etag: "e".into(),
        offset,
        len: 10,
        checksum: Default::default(),
        generation,
        hint: 0,
        blob_binding: None,
    };
    // A, B and C abut in one pack. Without B the request needs two runs.
    let shape = |runs: Vec<Run>| runs.into_iter().map(|(l, end, m)| (l.offset, end, m)).collect::<Vec<_>>();
    let all = abutting(vec![(2, at("p", 1, 20)), (0, at("p", 1, 0)), (1, at("p", 1, 10))]);
    assert_eq!(shape(all), vec![(0, 30, vec![(0, 0), (1, 10), (2, 20)])]);
    let sparse = abutting(vec![(0, at("p", 1, 0)), (1, at("p", 1, 20))]);
    assert_eq!(shape(sparse), vec![(0, 10, vec![(0, 0)]), (20, 30, vec![(1, 0)])]);
    let replaced = abutting(vec![(0, at("p", 1, 0)), (1, at("p", 2, 10)), (2, at("q", 1, 20))]);
    assert_eq!(replaced.len(), 3);
}
