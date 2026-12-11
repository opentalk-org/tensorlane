//! Pure Value-Edge planning, canonical `--keep`, SQL tiering, auto-indexing, and fenced GC rules.

use fg_model::edge::{
    AUTO_INDEX_LOCAL_US, AUTO_INDEX_REMOTE_US, CacheMode, DoneBits, FnIndexMode, GroupEff, MAX_GROUP_ROWS,
    SUPERGROUP_SIZE,
};
use fg_model::ids::{Domain, Key};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Sentinel mask key representing an unmasked (full) group.
pub fn all_mask() -> Key {
    Key::derive(Domain::Mask, &[b"ALL"])
}

/// Union-find style `--keep` map (`new_fn -> old_fn`), resolving every `fn_hash` to one canonical root.
#[derive(Clone, Debug, Default)]
pub struct KeepMap(pub BTreeMap<Key, Key>);

impl KeepMap {
    pub fn insert(&mut self, new_fn: Key, old_fn: Key) {
        if new_fn != old_fn {
            self.0.insert(new_fn, old_fn);
        }
    }
    pub fn canon_fn(&self, mut k: Key) -> Key {
        let mut seen = BTreeSet::new();
        while let Some(&prev) = self.0.get(&k) {
            if !seen.insert(k) {
                break;
            }
            k = prev;
        }
        k
    }
}

/// Per-file local parse summary cached by `(path, mtime, size, inode)` (never final transitive hash).
#[derive(Clone, Debug, Default)]
pub struct FileSummary {
    pub path: String,
    pub file_hash: Key,
    pub symbols: BTreeMap<String, Key>,
    pub refs: BTreeMap<String, Vec<(String, String)>>, // sym -> [(target_file, target_sym)]
    pub imported_pkgs: BTreeSet<String>,
}

/// Folds transitive `fn_hash` across all reached symbols + union of third-party packages in reached files.
pub fn fold_fn_hash(
    entry_file: &str,
    entry_sym: &str,
    summaries: &BTreeMap<String, FileSummary>,
    init_bytes: &[u8],
    lockfile_pkgs: &BTreeMap<String, String>,
) -> Result<Key> {
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    let mut sym_hashes: Vec<(String, String, Key)> = Vec::new();
    let mut reached_pkgs = BTreeSet::new();

    queue.push_back((entry_file.to_owned(), entry_sym.to_owned()));
    while let Some((file, sym)) = queue.pop_front() {
        if !visited.insert((file.clone(), sym.clone())) {
            continue;
        }
        let summary =
            summaries.get(&file).ok_or_else(|| Error::Plan(format!("missing parse summary for {file}")))?;
        let sym_hash = summary
            .symbols
            .get(&sym)
            .copied()
            .ok_or_else(|| Error::Plan(format!("missing symbol {sym} in {file}")))?;
        sym_hashes.push((file.clone(), sym.clone(), sym_hash));
        reached_pkgs.extend(summary.imported_pkgs.iter().cloned());
        if let Some(targets) = summary.refs.get(&sym) {
            for (tf, ts) in targets {
                queue.push_back((tf.clone(), ts.clone()));
            }
        }
    }
    sym_hashes.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

    let mut parts: Vec<Vec<u8>> = Vec::new();
    parts.push(init_bytes.to_vec());
    for (_, _, h) in &sym_hashes {
        parts.push(h.0.to_vec());
    }
    for pkg in &reached_pkgs {
        let ver = lockfile_pkgs.get(pkg).map(String::as_str).unwrap_or("");
        parts.push(format!("{pkg}={ver}").into_bytes());
    }
    let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
    Ok(Key::derive(Domain::Op, &refs))
}

/// Deterministic supergroup hash over up to 256 ordered group hashes.
pub fn supergroup_hash(groups: &[Key]) -> Key {
    debug_assert!(!groups.is_empty() && groups.len() <= SUPERGROUP_SIZE);
    let parts: Vec<&[u8]> = groups.iter().map(|g| g.0.as_slice()).collect();
    Key::derive(Domain::Supergroup, &parts)
}

/// Bottom-up edge hash using `canon_fn(F)` + upstream edges + composed mask.
pub fn edge_hash(canon_fn: Key, input_edges: &[Key], mask: Key) -> Key {
    let mut parts: Vec<&[u8]> = Vec::with_capacity(input_edges.len() + 2);
    parts.extend([canon_fn.0.as_slice(), mask.0.as_slice()]);
    parts.extend(input_edges.iter().map(|e| e.0.as_slice()));
    Key::derive(Domain::Edge, &parts)
}

/// Overlay edge hash for `keep=[op]` + SQL-predicated `refresh` (keeps `base_edge_v1` pure).
pub fn overlay_edge_hash(base_edge_v1: Key, pred_sql: &str, fn_v2: Key) -> Key {
    let canon: String = pred_sql.split_whitespace().collect::<Vec<_>>().join(" ");
    Key::derive(Domain::Edge, &[b"overlay", &base_edge_v1.0, canon.as_bytes(), &fn_v2.0])
}

/// Composed `WHERE` mask key (evaluates only over `parent_mask`-true rows).
pub fn composed_mask_hash(group: Key, parent_mask: Key, pred_sql: &str) -> Key {
    Key::derive(Domain::Mask, &[&group.0, &parent_mask.0, pred_sql.as_bytes()])
}

/// External zero-copy Parquet row-group key (fails loudly on ETag mutation).
pub fn parquet_group_hash(
    uri: &str,
    etag: &str,
    file_size: u64,
    mtime_ns: i64,
    rg_idx: u32,
    footer_hash: Key,
) -> Key {
    Key::derive(
        Domain::Group,
        &[
            uri.as_bytes(),
            etag.as_bytes(),
            &file_size.to_le_bytes(),
            &mtime_ns.to_le_bytes(),
            &rg_idx.to_le_bytes(),
            &footer_hash.0,
        ],
    )
}

/// Verifies multi-input `1->1` `fn(a, b)` columns share a single root group lineage.
pub fn check_single_root(roots: &[Key]) -> Result<Key> {
    let first = *roots.first().ok_or_else(|| Error::Plan("1->1 op requires at least one input".into()))?;
    if roots.iter().any(|&r| r != first) {
        return Err(Error::Plan(
            "multi-input 1->1 op requires all input columns to share one root group lineage; use an explicit SQL JOIN".into(),
        ));
    }
    Ok(first)
}

/// Supergroup plan computed from the 32-byte `done_bits` bitmask.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum SupergroupPlan {
    SkipAll,
    RunGroups(Vec<(usize, Key)>),
}

pub fn plan_supergroup(groups: &[Key], done_bits: DoneBits) -> SupergroupPlan {
    let missing: Vec<(usize, Key)> =
        done_bits.missing(groups.len()).into_iter().map(|i| (i, groups[i])).collect();
    if missing.is_empty() { SupergroupPlan::SkipAll } else { SupergroupPlan::RunGroups(missing) }
}

/// SQL operations allowed in Fieldgraph views (`docs/value-edge-model.md` §7).
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum SqlOp {
    Project,
    Filter { selectivity: Option<f64> },
    OrderBy { has_limit: bool, order_sensitive_consumer: bool },
    ScalarExpr,
    EquiJoin { right_groups: usize, is_left: bool },
    CrossJoin,
    GroupBy { associative: bool },
    Distinct,
    Window { partitioned: bool },
    FullOuterOrSubquery,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SqlTier {
    Tier1ZeroCopy,
    OrderByLazy,
    Tier2PerGroup,
    Tier3Incremental,
    Tier4Global,
}

/// Promotes lazy read-time `ORDER BY` to `Tier4Global` when `LIMIT` is present or rows exceed one group.
pub fn promote_order_by_tier(has_limit: bool, est_rows: u64) -> SqlTier {
    if has_limit || est_rows > MAX_GROUP_ROWS as u64 { SqlTier::Tier4Global } else { SqlTier::OrderByLazy }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SqlPlan {
    pub tier: SqlTier,
    pub needs_geff: bool,
    pub auto_compact_dense: bool,
}

pub fn classify_sql(op: SqlOp) -> SqlPlan {
    match op {
        SqlOp::Project => {
            SqlPlan { tier: SqlTier::Tier1ZeroCopy, needs_geff: false, auto_compact_dense: false }
        }
        SqlOp::Filter { selectivity } => {
            let compact = selectivity.is_some_and(|s| s < 0.05);
            SqlPlan { tier: SqlTier::Tier1ZeroCopy, needs_geff: compact, auto_compact_dense: compact }
        }
        SqlOp::OrderBy { has_limit: false, order_sensitive_consumer: false } => {
            SqlPlan { tier: SqlTier::OrderByLazy, needs_geff: false, auto_compact_dense: false }
        }
        SqlOp::OrderBy { .. } | SqlOp::CrossJoin | SqlOp::FullOuterOrSubquery => {
            SqlPlan { tier: SqlTier::Tier4Global, needs_geff: true, auto_compact_dense: false }
        }
        SqlOp::ScalarExpr => {
            SqlPlan { tier: SqlTier::Tier2PerGroup, needs_geff: false, auto_compact_dense: false }
        }
        SqlOp::EquiJoin { right_groups, .. } if right_groups <= 16 => {
            SqlPlan { tier: SqlTier::Tier2PerGroup, needs_geff: true, auto_compact_dense: false }
        }
        SqlOp::EquiJoin { .. }
        | SqlOp::GroupBy { .. }
        | SqlOp::Distinct
        | SqlOp::Window { partitioned: true } => {
            SqlPlan { tier: SqlTier::Tier3Incremental, needs_geff: true, auto_compact_dense: false }
        }
        SqlOp::Window { partitioned: false } => {
            SqlPlan { tier: SqlTier::Tier4Global, needs_geff: true, auto_compact_dense: false }
        }
    }
}

/// Latches per-`canon_fn` indexing mode on steady-state batches only (zero oscillation).
pub fn decide_index_mode(
    existing: Option<FnIndexMode>,
    explicit_override: Option<FnIndexMode>,
    rows_in: u64,
    worker_us: u64,
    remote_store: bool,
) -> Option<FnIndexMode> {
    if let Some(m) = explicit_override {
        return Some(m);
    }
    if existing.is_some() {
        return existing;
    }
    if rows_in == 0 || (rows_in < 64 && worker_us < 10_000) {
        return None; // Not a steady-state batch yet; wait before latching.
    }
    let us_per_row = worker_us / rows_in;
    let threshold = if remote_store { AUTO_INDEX_REMOTE_US } else { AUTO_INDEX_LOCAL_US };
    Some(if us_per_row >= threshold { FnIndexMode::ValueIndexed } else { FnIndexMode::GroupOnly })
}

/// Hysteresis state transition requiring 2 consecutive steady-state batches before flipping `FnIndexMode`.
pub fn decide_index_mode_hysteresis(
    current: FnIndexMode,
    streak: u8,
    avg_us: u64,
    batch_rows: u64,
    is_remote: bool,
    override_mode: Option<CacheMode>,
) -> (FnIndexMode, u8) {
    match override_mode {
        Some(CacheMode::Value) => return (FnIndexMode::ValueIndexed, 0),
        Some(CacheMode::Group) => return (FnIndexMode::GroupOnly, 0),
        Some(CacheMode::Auto) | None => {}
    }
    if batch_rows == 0 || (batch_rows < 64 && avg_us.saturating_mul(batch_rows) < 10_000) {
        return (current, streak);
    }
    let thresh = if is_remote { AUTO_INDEX_REMOTE_US } else { AUTO_INDEX_LOCAL_US };
    let desired = if avg_us >= thresh { FnIndexMode::ValueIndexed } else { FnIndexMode::GroupOnly };
    if desired == current {
        (current, 0)
    } else if streak.saturating_add(1) >= 2 {
        (desired, 0)
    } else {
        (current, streak + 1)
    }
}

/// Fast 64-byte (512-bit) Bloom filter for Tier 2 right-join edit pruning.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct BloomFilter64(pub [u64; 8]);

impl BloomFilter64 {
    fn probes(bytes: &[u8]) -> [usize; 4] {
        let h = blake3::hash(bytes);
        let b = h.as_bytes();
        [
            (u16::from_le_bytes([b[0], b[1]]) as usize) & 511,
            (u16::from_le_bytes([b[2], b[3]]) as usize) & 511,
            (u16::from_le_bytes([b[4], b[5]]) as usize) & 511,
            (u16::from_le_bytes([b[6], b[7]]) as usize) & 511,
        ]
    }

    pub fn insert_bytes(&mut self, bytes: &[u8]) {
        for bit in Self::probes(bytes) {
            self.0[bit >> 6] |= 1u64 << (bit & 63);
        }
    }

    pub fn may_contain_bytes(&self, bytes: &[u8]) -> bool {
        Self::probes(bytes).into_iter().all(|bit| (self.0[bit >> 6] >> (bit & 63)) & 1 == 1)
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        self.0.iter().zip(other.0.iter()).any(|(a, b)| (a & b) != 0)
    }
}

/// Section 1 partial-failure folding threshold: fold after 8 partial runs per `(edge, G)`.
pub fn needs_partial_failure_fold(partial_run_count: usize) -> bool {
    partial_run_count >= 8
}

/// Follows `pack_redirect(old -> new)` chains safely for GC liveness.
pub fn resolve_pack_redirect(mut pack_id: u64, redirects: &BTreeMap<u64, u64>) -> u64 {
    let mut seen = BTreeSet::new();
    while let Some(&next) = redirects.get(&pack_id) {
        if !seen.insert(pack_id) {
            break;
        }
        pack_id = next;
    }
    pack_id
}

#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct GcPlan {
    pub to_tombstone: Vec<String>,
    pub to_delete: Vec<String>,
}

/// 2-step fenced GC planner:
/// - Phase 1a: tombstone unreferenced containers older than `retention_ms`.
/// - Phase 1b: physically delete tombstoned containers only after all leases started before
///   `tombstoned_at_ms` have finished (`active_min_lease_start_ms > tombstoned_at_ms`).
pub fn plan_fenced_gc(
    owned: &[(String, i64)], // (container_ref, created_at_ms)
    live: &BTreeSet<String>,
    tombstones: &BTreeMap<String, i64>,
    now_ms: i64,
    retention_ms: i64,
    active_min_lease_start_ms: Option<i64>,
) -> GcPlan {
    let mut plan = GcPlan::default();
    for (c, created_at) in owned {
        if live.contains(c) {
            continue;
        }
        if let Some(&tomb_at) = tombstones.get(c) {
            let safe = active_min_lease_start_ms.is_none_or(|min_start| min_start > tomb_at);
            if safe {
                plan.to_delete.push(c.clone());
            }
        } else if now_ms.saturating_sub(*created_at) >= retention_ms {
            plan.to_tombstone.push(c.clone());
        }
    }
    plan
}

/// Size-tiered fan-in-8 compaction selector (O(N log N) write amp) + `>10%` deleted group trigger.
/// Input: `(seq, bytes, deleted_ratio)`.
pub fn plan_size_tiered_compaction(groups: &[(u64, usize, f64)]) -> Vec<Vec<u64>> {
    let mut batches = Vec::new();
    let mut buckets: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
    for &(seq, bytes, del_ratio) in groups {
        if del_ratio > 0.10 {
            batches.push(vec![seq]);
            continue;
        }
        let tier = if bytes == 0 { 0 } else { (bytes.ilog2()) / 3 }; // power-of-8 size tiers
        buckets.entry(tier).or_default().push(seq);
    }
    for (_, seqs) in buckets {
        for chunk in seqs.as_chunks::<8>().0 {
            batches.push(chunk.to_vec());
        }
    }
    batches
}

/// Computes `G_eff` digest for a group list (row-set-sensitive views/joins).
pub fn geff_list_hash(groups: &[GroupEff]) -> Key {
    let digests: Vec<Key> = groups.iter().map(GroupEff::digest).collect();
    let parts: Vec<&[u8]> = digests.iter().map(|d| d.0.as_slice()).collect();
    Key::derive(Domain::Supergroup, &parts)
}

#[cfg(test)]
#[path = "tests/value_edge.rs"]
mod tests;
