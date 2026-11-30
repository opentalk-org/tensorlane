//! The dep graph of pending publish parts: the commit closure (a greatest fixed point).
//!
//! A dep names what a part read live. A `[block, i]` file is named by its file id, so only that
//! file meets it; a re-addressable output (a cell run, 1→N children `P++[i]`) is named by its
//! addresses, with no generation, so any gen's recompute of the region meets it.

use std::collections::BTreeSet;

/// One publish part: what it read live and what it provides.
pub struct Part<D> {
    pub deps: Vec<D>,
    pub provides: Vec<D>,
}

/// The number of parts taken from each stream (pending parts in seq order): each stream's longest
/// prefix whose deps are committed or provided by taken parts. Cycles commit together.
pub fn closure<D: Ord>(streams: &[&[Part<D>]], committed: impl Fn(&D) -> bool) -> Vec<usize> {
    let mut take: Vec<usize> = streams.iter().map(|s| s.len()).collect();
    loop {
        let taken = || streams.iter().zip(&take).flat_map(|(s, &n)| &s[..n]);
        let provided: BTreeSet<&D> = taken().flat_map(|p| &p.provides).collect();
        let met = |d: &D| committed(d) || provided.contains(d);
        let cut = |(s, &n): (&&[Part<D>], &usize)| {
            s[..n]
                .iter()
                .position(|p| !p.deps.iter().all(met))
                .unwrap_or(n)
        };
        let next: Vec<usize> = streams.iter().zip(&take).map(cut).collect();
        if next == take {
            return take;
        }
        take = next;
    }
}

#[cfg(test)]
mod tests;
