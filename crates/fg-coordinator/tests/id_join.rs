//! Opt-in speed check (risk 6): the round's `_id` merge-join (`validate::ids`) over parts from 100
//! simulated nodes, even and skewed, against the commit interval. `benches/speed/
//! test_ops_overhead.py` runs it in release: `cargo test --release -p fg-coordinator --test
//! id_join -- --ignored --nocapture`. Prints one JSON line per case.

use fg_coordinator::validate::{At, ids};
use fg_model::formats::Row;
use fg_model::ids::{FileId, JobId, Key, Pos};
use std::time::Instant;

const NODES: usize = 100;
const ROWS: usize = 1_000_000; // `_id`s per round across the nodes

fn key(mut x: u64) -> Key {
    let mut out = [0u8; 16];
    for half in out.chunks_mut(8) {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        half.copy_from_slice(&(z ^ (z >> 31)).to_be_bytes());
    }
    Key(out)
}

/// The sorted `_id`s of each node's part: node 0 holds `share` of the rows, the rest split evenly.
fn parts(share: f64) -> Vec<Vec<(Key, At)>> {
    let first = (ROWS as f64 * share) as usize;
    let sizes = std::iter::once(first).chain(std::iter::repeat_n((ROWS - first) / (NODES - 1), NODES - 1));
    let mut next = 0u64;
    let mut out = Vec::new();
    for (node, n) in sizes.enumerate() {
        let mut part = Vec::with_capacity(n);
        for i in 0..n {
            next += 1;
            part.push((
                key(next),
                (Pos(vec![node as i64, i as i64]), Row { file: FileId(node as u64), row: i as u32 }),
            ));
        }
        part.sort_unstable_by_key(|(k, _)| *k);
        out.push(part);
    }
    out
}

#[test]
#[ignore = "speed: run by benches/speed in release"]
fn id_merge_join_cpu_per_round() {
    for (case, share) in [("even", 1.0 / NODES as f64), ("skewed", 0.5)] {
        let parts = parts(share);
        // 1% of the round's ids were committed by an earlier job: upserts.
        let mut hit: Vec<(Key, At)> = parts.iter().flat_map(|p| p.iter().step_by(100).cloned()).collect();
        hit.sort_unstable_by_key(|(k, _)| *k);
        let committed = [(JobId(0), hit.as_slice())];
        let sides: Vec<(JobId, &[(Key, At)])> =
            parts.iter().enumerate().map(|(i, p)| (JobId(i as u64 + 1), p.as_slice())).collect();
        let start = Instant::now();
        let out = ids(&committed, &sides, &[]);
        let secs = start.elapsed().as_secs_f64();
        assert_eq!(out.deletes.len(), hit.len(), "every committed hit is an upsert");
        println!(r#"{{"case": "{case}", "nodes": {NODES}, "rows": {ROWS}, "secs": {secs}}}"#);
    }
}
