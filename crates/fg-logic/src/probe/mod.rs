//! Cache-probe search over key-map runs, without I/O: the caller fetches byte ranges. A probe
//! reads a run's Bloom block and, only on a Bloom hit, the one page its fence keys pick.

use crate::merge::kway;
use fg_model::Result;
use fg_model::key::Key;
use fg_model::keymap_page::{Footer, Payload, bloom_has, decode_page};
use std::ops::Range;

/// The page of a run that can hold `key`: the last whose fence key is at most `key`.
pub fn page(footer: &Footer, key: &Key) -> Option<usize> {
    footer.fences.partition_point(|f| f <= key).checked_sub(1)
}

/// Looks `key` up in `runs`, newest first: the newest run holding it wins. `fetch(run, range)`
/// returns those bytes of that run.
pub fn probe<P: Payload>(
    runs: &[Footer],
    key: &Key,
    mut fetch: impl FnMut(usize, Range<u64>) -> Vec<u8>,
) -> Result<Option<P>> {
    for (r, footer) in runs.iter().enumerate() {
        let Some(i) = page(footer, key) else { continue };
        if !bloom_has(&fetch(r, footer.bloom_block(key)), key) {
            continue;
        }
        let entries = decode_page::<P>(&fetch(r, footer.page(i)))?;
        if let Ok(e) = entries.binary_search_by(|e| e.0.cmp(key)) {
            return Ok(Some(entries[e].1));
        }
    }
    Ok(None)
}

/// Merges sorted runs, newest first, into one sorted run where the newest entry per key wins.
pub fn merge<P, I: Iterator<Item = (Key, P)>>(runs: Vec<I>) -> impl Iterator<Item = (Key, P)> {
    let mut last = None;
    kway(runs).filter_map(move |(k, _, p)| (last.replace(k) != Some(k)).then_some((k, p)))
}

#[cfg(test)]
mod tests;
