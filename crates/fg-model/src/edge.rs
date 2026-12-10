//! Pure Value-Edge model layouts (docs/value-edge-model.md v3). No I/O.
use crate::ids::{Domain, Key};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
pub const SUPERGROUP_SIZE: usize = 256;
pub const TARGET_GROUP_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_GROUP_BYTES: usize = 128 * 1024 * 1024;
pub const MIN_GROUP_ROWS: usize = 4_096;
pub const MAX_GROUP_ROWS: usize = 2_000_000;
pub const BLOB_INLINE_MAX: usize = 64 * 1024;
pub const BLOB_PACK_MAX: usize = 4 * 1024 * 1024;
pub const EPACK_EDGE_MAX: usize = 256 * 1024;
pub const INDEX_INLINE_MAX: usize = 32;
pub const INLINE_SNAPSHOT_MAX: usize = 4 * 1024;
pub const INLINE_DEL_BITMAP_MAX: usize = 4 * 1024;
pub const AUTO_INDEX_LOCAL_US: u64 = 50;
pub const AUTO_INDEX_REMOTE_US: u64 = 500;

/// Logical group token for row-set-sensitive ops (SQL joins, GROUP BY, compacted WHERE).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct GroupEff {
    pub group: Key,
    pub del_seq: u64,
}
impl GroupEff {
    pub fn new(group: Key, del_seq: u64) -> Self {
        Self { group, del_seq }
    }
    pub fn digest(&self) -> Key {
        Key::derive(Domain::Group, &[&self.group.0, &self.del_seq.to_le_bytes()])
    }
}

/// 256-bit completion bitmask for one supergroup (32 bytes in `_catalog.sqlite`).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct DoneBits(pub [u8; 32]);
impl DoneBits {
    pub fn get(&self, idx: usize) -> bool {
        (self.0[idx / 8] >> (idx % 8)) & 1 == 1
    }
    pub fn set(&mut self, idx: usize) {
        self.0[idx / 8] |= 1 << (idx % 8);
    }
    pub fn clear(&mut self, idx: usize) {
        self.0[idx / 8] &= !(1 << (idx % 8));
    }
    pub fn count_ones(&self) -> usize {
        self.0.iter().map(|b| b.count_ones() as usize).sum()
    }
    pub fn is_complete(&self, len: usize) -> bool {
        (0..len).all(|i| self.get(i))
    }
    pub fn missing(&self, len: usize) -> Vec<usize> {
        (0..len).filter(|&i| !self.get(i)).collect()
    }
}

/// 32-byte blob descriptor: authoritative 16B `blob_hash` + physical pack hint (`hint_pack_id == 0` = standalone).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
pub struct BlobDesc {
    pub blob_hash: Key,
    pub hint_pack_id: u64,
    pub hint_off: u32,
    pub hint_len: u32,
}
impl BlobDesc {
    pub const SIZE: usize = 32;
    pub fn standalone(blob_hash: Key, len: u32) -> Self {
        Self { blob_hash, hint_pack_id: 0, hint_off: 0, hint_len: len }
    }
    pub fn packed(blob_hash: Key, pack_id: u64, off: u32, len: u32) -> Self {
        Self { blob_hash, hint_pack_id: pack_id, hint_off: off, hint_len: len }
    }
    pub fn is_standalone(&self) -> bool {
        self.hint_pack_id == 0
    }
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut out = [0u8; Self::SIZE];
        out[0..16].copy_from_slice(&self.blob_hash.0);
        out[16..24].copy_from_slice(&self.hint_pack_id.to_le_bytes());
        out[24..28].copy_from_slice(&self.hint_off.to_le_bytes());
        out[28..32].copy_from_slice(&self.hint_len.to_le_bytes());
        out
    }
    pub fn from_bytes(b: &[u8]) -> Result<Self> {
        if b.len() != Self::SIZE {
            return Err(Error::Corrupt(format!("blob desc len {} != 32", b.len())));
        }
        Ok(Self {
            blob_hash: Key(b[0..16].try_into().unwrap()),
            hint_pack_id: u64::from_le_bytes(b[16..24].try_into().unwrap()),
            hint_off: u32::from_le_bytes(b[24..28].try_into().unwrap()),
            hint_len: u32::from_le_bytes(b[28..32].try_into().unwrap()),
        })
    }
}

/// Latched per-`canon_fn` indexing mode (never oscillates per call).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum FnIndexMode {
    GroupOnly,
    ValueIndexed,
}

/// Value stored in `index/<canon_fn>/`: `<= 32 B` outputs inline at L1+, larger outputs point to an edge.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum IndexValue {
    Inline(Vec<u8>),
    EdgeRef { edge_file: String, row: u32, count: u32 },
}

/// Inline (`<= 4 KiB`) or spilled (`deletions/<hash>.roaring`) sorted deleted row offsets.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub enum DelBitmap {
    #[default]
    Empty,
    Inline(Vec<u32>),
    Spilled {
        hash: Key,
        count: u32,
    },
}
impl DelBitmap {
    pub fn from_offsets(mut offs: Vec<u32>) -> Self {
        offs.sort_unstable();
        offs.dedup();
        if offs.is_empty() { Self::Empty } else { Self::Inline(offs) }
    }
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }
    pub fn count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Inline(v) => v.len(),
            Self::Spilled { count, .. } => *count as usize,
        }
    }
    pub fn contains_inline(&self, row: u32) -> Option<bool> {
        match self {
            Self::Empty => Some(false),
            Self::Inline(v) => Some(v.binary_search(&row).is_ok()),
            Self::Spilled { .. } => None,
        }
    }
    pub fn needs_spill(&self) -> bool {
        matches!(self, Self::Inline(v) if v.len() * 4 > INLINE_DEL_BITMAP_MAX)
    }
}

/// Dense prefix-sum array for O(1) `parent_row_idx -> [start, end)` `1->N` deletion propagation.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct ChildEndOffsets(pub Vec<u64>);
impl ChildEndOffsets {
    pub fn from_counts(counts: &[u32]) -> Self {
        let mut acc = 0u64;
        Self(
            counts
                .iter()
                .map(|&c| {
                    acc += u64::from(c);
                    acc
                })
                .collect(),
        )
    }
    pub fn slice(&self, parent_row: usize) -> Option<(u64, u64)> {
        let end = *self.0.get(parent_row)?;
        Some((if parent_row == 0 { 0 } else { self.0[parent_row - 1] }, end))
    }
    pub fn total_children(&self) -> u64 {
        self.0.last().copied().unwrap_or(0)
    }
}

/// Per-group zone-map statistics aggregated into `stats/<supergroup>_<edge>.parquet`.
#[derive(Clone, PartialEq, Debug, Default, Serialize, Deserialize)]
pub struct GroupStats {
    pub group: Key,
    pub row_count: u64,
    pub null_count: u64,
    pub non_finite_count: u64,
    pub min_f64: Option<f64>,
    pub max_f64: Option<f64>,
    pub min_i64: Option<i64>,
    pub max_i64: Option<i64>,
    pub min_str: Option<String>,
    pub max_str: Option<String>,
}
impl GroupStats {
    pub fn may_match_f64_gt(&self, threshold: f64) -> bool {
        self.max_f64.is_none_or(|m| m > threshold)
    }
    pub fn may_match_f64_lt(&self, threshold: f64) -> bool {
        self.min_f64.is_none_or(|m| m < threshold)
    }
    pub fn may_match_i64_eq(&self, target: i64) -> bool {
        self.min_i64.zip(self.max_i64).is_none_or(|(lo, hi)| (lo..=hi).contains(&target))
    }
}

/// Global-seq durable commit record written to `_commits/<seq:012>.cbor` via `If-None-Match`.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct CommitRecord {
    pub seq: u64,
    pub epoch: u64,
    pub timestamp_ms: i64,
    pub ops: Vec<CommitOp>,
}
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum CommitOp {
    EpochFence {
        new_epoch: u64,
        holder: String,
    },
    AppendSource {
        source_id: String,
        seq: u64,
        group: Key,
    },
    DeleteRows {
        source_id: String,
        seq: u64,
        del_seq: u64,
        added_offsets: Vec<u32>,
        spilled_hash: Option<Key>,
    },
    CompactSource {
        source_id: String,
        old_seqs: Vec<(u64, u64)>,
        new_seq: u64,
        new_group: Key,
    },
    SetSupergroupDone {
        supergroup: Key,
        edge_hash: Key,
        canon_fn: Key,
        mask: Key,
        del_seq: u64,
        done_bits: DoneBits,
    },
    SetSupergroupEpack {
        supergroup: Key,
        edge: Key,
        epack_ref: String,
    },
    RegisterKeyMapRun {
        map_id: String,
        level: u8,
        run_ref: String,
    },
    DropKeyMapRuns {
        map_id: String,
        run_refs: Vec<String>,
    },
    SetPackRedirect {
        old_pack_id: u64,
        new_pack_id: u64,
    },
    SetFnKeep {
        new_fn: Key,
        old_fn: Key,
    },
    SetFnIndexMode {
        canon_fn: Key,
        mode: FnIndexMode,
    },
    RecordRun {
        run_id: String,
        project: String,
        snapshot_inline: Option<Vec<u8>>,
        snapshot_path: Option<String>,
        pinned: bool,
    },
    SetExternalPin {
        owner_project: String,
        container_ref: String,
        held_by_project: String,
    },
    ClearExternalPins {
        held_by_project: String,
    },
    Tombstone {
        container_ref: String,
        tombstoned_at_ms: i64,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub enum CacheMode {
    #[default]
    Auto,
    Value,
    Group,
}
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct GcBudget {
    pub max_containers: Option<usize>,
    pub max_bytes: Option<u64>,
    pub max_duration_ms: Option<u64>,
}
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct RunSnapshotEntry {
    pub source_id: String,
    pub supergroups: Vec<Key>,
    pub edges: Vec<(String, Key)>,
}

/// 1-bit per-row failure bitmap with automatic sparse `row_idx` or dense byte encoding.
#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct EdgeFailureBitmap {
    pub row_count: u32,
    bits: Vec<u8>,
}
impl EdgeFailureBitmap {
    pub fn new(row_count: usize) -> Self {
        Self { row_count: row_count as u32, bits: vec![0u8; row_count.div_ceil(8)] }
    }
    pub fn set_failed(&mut self, row: usize) {
        if row >= self.row_count as usize {
            (self.row_count, _) = ((row + 1) as u32, self.bits.resize((row + 1).div_ceil(8), 0));
        }
        self.bits[row / 8] |= 1 << (row % 8);
    }
    pub fn is_failed(&self, row: usize) -> bool {
        row < self.row_count as usize && ((self.bits[row / 8] >> (row % 8)) & 1 == 1)
    }
    pub fn failed_count(&self) -> usize {
        self.bits.iter().map(|b| b.count_ones() as usize).sum()
    }
    pub fn failed_rows(&self) -> Vec<u32> {
        (0..self.row_count as usize).filter(|&r| self.is_failed(r)).map(|r| r as u32).collect()
    }
    pub fn to_bytes(&self) -> Vec<u8> {
        let (failed, sparse) = (self.failed_count(), 4 + self.failed_count() * 4 < self.bits.len());
        let mut out = vec![u8::from(!sparse)];
        out.extend_from_slice(&self.row_count.to_le_bytes());
        if sparse {
            out.extend_from_slice(&(failed as u32).to_le_bytes());
            out.extend(self.failed_rows().into_iter().flat_map(u32::to_le_bytes));
        } else {
            out.extend_from_slice(&self.bits);
        }
        out
    }
    pub fn from_bytes(b: &[u8]) -> Result<Self> {
        let u32_le = |s: &[u8]| u32::from_le_bytes(s.try_into().unwrap());
        if b.len() < 5 {
            return Err(Error::Corrupt("failure bitmap too short".into()));
        }
        let row_count = u32_le(&b[1..5]);
        match b[0] {
            0 if b.len() >= 9 && b.len() == 9 + u32_le(&b[5..9]) as usize * 4 => {
                let mut out = Self::new(row_count as usize);
                for row in b[9..].as_chunks::<4>().0.iter().map(|c| u32::from_le_bytes(*c) as usize) {
                    if row >= row_count as usize {
                        return Err(Error::Corrupt(format!("failed row {row} >= {row_count}")));
                    }
                    out.set_failed(row);
                }
                Ok(out)
            }
            1 if b.len() == 5 + (row_count as usize).div_ceil(8) => {
                Ok(Self { row_count, bits: b[5..].to_vec() })
            }
            t => Err(Error::Corrupt(format!("corrupt failure bitmap tag {t} len {}", b.len()))),
        }
    }
}

macro_rules! path_fn {
    ($name:ident($($p:ident: $t:ty),*) => $fmt:literal) => {
        pub fn $name($($p: $t),*) -> String { format!($fmt) }
    };
}
path_fn!(commit_path(seq: u64) => "_commits/{seq:012}.cbor");
path_fn!(group_path(group: Key) => "groups/{group}.lance");
path_fn!(deletion_path(hash: Key) => "deletions/{hash}.roaring");
path_fn!(edge_path(edge: Key, group: Key) => "edges/{edge}/{group}.lance");
path_fn!(epack_path(round_id: u64) => "epacks/{round_id:012}.epack");
path_fn!(mask_path(mask: Key) => "masks/{mask}.lance");
path_fn!(stats_path(supergroup: Key, edge: Key) => "stats/{supergroup}_{edge}.parquet");
path_fn!(blob_standalone_path(blob_hash: Key) => "blobs/{blob_hash}.blob");
path_fn!(run_path(run_id: &str) => "runs/{run_id}.parquet");

/// `.tlane`-resolved table definition for pure Value-Edge execution & SQL.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VeTableDef {
    pub source_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_ord: Option<usize>,
    pub root_cols: Vec<(String, usize)>,
    pub derived_edges: std::collections::BTreeMap<String, Key>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_sql: Option<String>,
}
#[cfg(test)]
#[path = "tests/edge.rs"]
mod tests;
