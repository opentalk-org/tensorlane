//! Dense row identity: a keyed, invertible permutation of allocation
//! positions under a row namespace, and its hexadecimal rendering.
use arrow_array::{ArrayRef, builder::StringBuilder};
use std::sync::Arc;
use tl_graph::LineageId;

/// The 16-byte identity of one row.
pub type RowId = [u8; 16];

/// A dense ID is a keyed permutation of the allocation position: a 128-bit
/// Feistel network over (0, position) keyed by the namespace. It reveals
/// only allocation order to a holder of the key, and inverts without any
/// per-row index; the zero half authenticates a decoded position.
pub fn dense_ids(namespace: &LineageId, positions: &[u64]) -> Vec<RowId> {
    let key = row_key(namespace);
    positions.iter().map(|p| feistel(&key, [0, *p], false)).collect()
}
/// The position whose dense ID is `id`, if the ID belongs to this namespace.
pub fn dense_position(namespace: &LineageId, id: &RowId) -> Option<u64> {
    let key = row_key(namespace);
    let halves = [&id[..8], &id[8..]].map(|h| u64::from_le_bytes(h.try_into().unwrap_or_default()));
    let plain = feistel(&key, halves, true);
    let [zero, position] =
        [&plain[..8], &plain[8..]].map(|h| u64::from_le_bytes(h.try_into().unwrap_or_default()));
    (zero == 0).then_some(position)
}
fn row_key(namespace: &LineageId) -> [u8; 32] {
    blake3::derive_key("org.tensorlane.row.v2", namespace.0.as_bytes())
}
fn feistel(key: &[u8; 32], [mut left, mut right]: [u64; 2], inverse: bool) -> RowId {
    const ROUNDS: u8 = 4;
    let round = |i: u8, half: u64| {
        let mut input = [0; 9];
        input[0] = i;
        input[1..].copy_from_slice(&half.to_le_bytes());
        let out = blake3::keyed_hash(key, &input);
        u64::from_le_bytes(out.as_bytes()[..8].try_into().unwrap_or_default())
    };
    for i in 0..ROUNDS {
        if inverse {
            (left, right) = (right ^ round(ROUNDS - 1 - i, left), left);
        } else {
            (left, right) = (right, left ^ round(i, right));
        }
    }
    let mut id = [0; 16];
    id[..8].copy_from_slice(&left.to_le_bytes());
    id[8..].copy_from_slice(&right.to_le_bytes());
    id
}

pub fn render_ids(values: Vec<RowId>) -> ArrayRef {
    let mut ids = StringBuilder::with_capacity(values.len(), values.len() * 32);
    let mut bytes = [0; 32];
    for id in values {
        bytes[..16].copy_from_slice(&id);
        ids.append_value(&blake3::Hash::from_bytes(bytes).to_hex().as_str()[..32]);
    }
    Arc::new(ids.finish())
}

#[cfg(test)]
#[test]
fn dense_ids_invert_only_under_their_namespace() {
    let (a, b) = (LineageId("a".into()), LineageId("b".into()));
    let positions = [0, 1, 2047, 2048, u64::MAX];
    let ids = dense_ids(&a, &positions);
    assert_eq!(ids.iter().collect::<std::collections::BTreeSet<_>>().len(), positions.len());
    for (id, p) in ids.iter().zip(positions) {
        assert_eq!(dense_position(&a, id), Some(p));
        assert_eq!(dense_position(&b, id), None);
    }
}
