//! Key-interval partitions need no shuffle when every contributing block on
//! every side lies entirely before or after each ordered cut. Equal keys
//! therefore always meet on one worker, for merges, equijoins and groups.
use crate::remote::*;

/// Split all inputs at up to `n - 1` cuts between non-overlapping key
/// ranges, balancing rows. Parts follow key order, reversed when
/// descending. Unknown bounds or a single feasible part yield None.
pub fn split_key_ranges(
    reads: &QueryGrants,
    keys: &Map<Hash, usize>,
    descending: bool,
    n: usize,
) -> Option<Vec<QueryGrants>> {
    if keys.len() != reads.blocks.len() || keys.is_empty() || reads.budget.is_some() || n < 2 {
        return None;
    }
    // An empty side has no bounds but cannot straddle a cut either.
    let mut ranges = Vec::new();
    for (root, pages) in &reads.blocks {
        let key = keys.get(root)?;
        for page in pages {
            let (lo, hi) = *page.ranges.get(key)?;
            ranges.push((lo, hi, page.rows as u64));
        }
    }
    ranges.sort_unstable();
    let total: u64 = ranges.iter().map(|r| r.2).sum();
    // Every feasible cut, as (inclusive upper key, rows before it).
    let mut feasible = Vec::new();
    let (mut high, mut rows) = (ranges.first()?.1, 0u64);
    for window in ranges.windows(2) {
        let ((_, hi, size), (lo, ..)) = (window[0], window[1]);
        high = high.max(hi);
        rows += size;
        if high < lo {
            feasible.push((high, rows));
        }
    }
    // Pick the feasible cut nearest each quantile, strictly increasing.
    let mut cuts: Vec<i64> = Vec::new();
    for j in 1..n as u64 {
        let target = total.saturating_mul(j) / n as u64;
        let best = feasible
            .iter()
            .filter(|(key, _)| cuts.last().is_none_or(|last| key > last))
            .min_by_key(|(_, before)| before.abs_diff(target));
        let Some(best) = best else { break };
        cuts.push(best.0);
    }
    if cuts.is_empty() {
        return None;
    }
    let mut parts: Vec<QueryGrants> = (0..=cuts.len()).map(|_| QueryGrants::default()).collect();
    for (root, pages) in &reads.blocks {
        let key = keys.get(root)?;
        for part in &mut parts {
            part.blocks.insert(root.clone(), Vec::new());
        }
        for page in pages {
            let index = cuts.partition_point(|cut| *cut < page.ranges[key].0);
            parts[index].blocks.get_mut(root)?.push(page.clone());
        }
    }
    if descending {
        parts.reverse();
    }
    let count = parts.len();
    for (i, part) in parts.iter_mut().enumerate() {
        part.range = Some((i, count));
    }
    Some(parts)
}
