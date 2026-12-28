//! Pure range coalescing: trade a few skipped bytes for fewer requests.
use std::cmp::Reverse;
use std::ops::Range;

use bytes::Bytes;
use tl_core::{Result, invalid, runtime};

const MAX_GAP: u64 = 1 << 20;
const MAX_SPAN: u64 = 16 << 20;

/// Reads that cover a set of requested ranges, and where each request lies inside them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangePlan {
    fetches: Vec<Range<u64>>,
    /// `(fetch, bytes within it)` per request in caller order. `None` for an empty request.
    slots: Vec<Option<(usize, Range<usize>)>>,
}

/// Merge requests separated by at most 1 MiB while the merged read spans at most 16 MiB.
/// One request larger than that stays a single read, which returns it without a copy.
pub fn coalesce_ranges(ranges: &[Range<u64>]) -> Result<RangePlan> {
    if let Some(range) = ranges.iter().find(|range| range.start > range.end) {
        return Err(invalid(format!("reversed byte range {range:?}")));
    }
    let mut order: Vec<usize> = (0..ranges.len()).filter(|&i| !ranges[i].is_empty()).collect();
    // Of the ranges with one start the longest comes first and covers the others.
    order.sort_unstable_by_key(|&i| (ranges[i].start, Reverse(ranges[i].end)));
    let mut fetches: Vec<Range<u64>> = Vec::new();
    let mut slots = vec![None; ranges.len()];
    for i in order {
        let range = &ranges[i];
        match fetches.last_mut() {
            Some(last)
                if range.end <= last.end
                    || (range.start.saturating_sub(last.end) <= MAX_GAP
                        && range.end - last.start <= MAX_SPAN) =>
            {
                last.end = last.end.max(range.end);
            }
            _ => fetches.push(range.clone()),
        }
        let base = fetches[fetches.len() - 1].start;
        let within = |at: u64| usize::try_from(at - base).map_err(runtime);
        slots[i] = Some((fetches.len() - 1, within(range.start)?..within(range.end)?));
    }
    Ok(RangePlan { fetches, slots })
}

impl RangePlan {
    /// Ascending ranges to read.
    pub fn fetches(&self) -> &[Range<u64>] {
        &self.fetches
    }

    /// Cut the requested ranges out of `bodies`, one per fetch, in caller order and without copying.
    pub fn slice(&self, bodies: &[Bytes]) -> Result<Vec<Bytes>> {
        let complete = |(range, body): (&Range<u64>, &Bytes)| range.end - range.start == body.len() as u64;
        if bodies.len() != self.fetches.len() || !self.fetches.iter().zip(bodies).all(complete) {
            return Err(runtime("range reads do not match their plan"));
        }
        let cut = |slot: &Option<(usize, Range<usize>)>| {
            slot.as_ref().map_or_else(Bytes::new, |(fetch, within)| bodies[*fetch].slice(within.clone()))
        };
        Ok(self.slots.iter().map(cut).collect())
    }
}

#[cfg(test)]
// A list holding one byte range is what these calls take.
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    #[test]
    fn merges_up_to_the_gap_and_span_limits() {
        let fetches = |ranges: &[Range<u64>]| coalesce_ranges(ranges).unwrap().fetches;
        assert_eq!(fetches(&[0..10, 10 + MIB..20 + MIB]), [0..20 + MIB]);
        assert_eq!(fetches(&[0..10, 11 + MIB..20 + MIB]), [0..10, 11 + MIB..20 + MIB]);
        assert_eq!(fetches(&[0..8 * MIB, 8 * MIB..16 * MIB]), [0..16 * MIB]);
        assert_eq!(fetches(&[0..8 * MIB, 8 * MIB..16 * MIB + 1]), [0..8 * MIB, 8 * MIB..16 * MIB + 1]);
        // An oversized request stays whole and absorbs only what it already covers.
        assert_eq!(fetches(&[0..40 * MIB, 5..6, 40 * MIB..41 * MIB]), [0..40 * MIB, 40 * MIB..41 * MIB]);
        assert_eq!(fetches(&[0..10 * MIB, 0..20 * MIB]), [0..20 * MIB]);
        assert_eq!(fetches(&[7..7]), []);
        assert!(coalesce_ranges(&[Range { start: 2, end: 1 }]).is_err());
    }

    #[test]
    fn slices_unsorted_overlapping_requests_in_caller_order() {
        let data = Bytes::from((0..4 * MIB).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let ranges = [3 * MIB..3 * MIB + 9, 5..5, 100..200, 0..150, 100..200, 2 * MIB..2 * MIB + 1, 199..200];
        let plan = coalesce_ranges(&ranges).unwrap();
        let bodies: Vec<_> =
            plan.fetches.iter().map(|r| data.slice(r.start as usize..r.end as usize)).collect();
        assert_eq!(plan.fetches.len(), 2);
        for (range, part) in ranges.iter().zip(plan.slice(&bodies).unwrap()) {
            assert_eq!(part, data[range.start as usize..range.end as usize]);
        }
        assert!(plan.slice(&bodies[..1]).is_err());
        assert!(plan.slice(&[bodies[0].clone(), bodies[1].slice(1..)]).is_err());
    }
}
