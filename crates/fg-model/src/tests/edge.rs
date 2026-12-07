use crate::edge::*;
use crate::ids::{Domain, Key};

#[test]
fn done_bits_tracks_256_groups_in_32_bytes() {
    assert_eq!(std::mem::size_of::<DoneBits>(), 32);
    let mut bits = DoneBits::default();
    assert_eq!(bits.count_ones(), 0);
    assert!(!bits.is_complete(3));
    assert_eq!(bits.missing(3), vec![0, 1, 2]);
    for i in [0, 7, 8, 63, 255] {
        bits.set(i);
        assert!(bits.get(i));
    }
    assert_eq!(bits.count_ones(), 5);
    bits.clear(7);
    assert!(!bits.get(7));
    let mut full = DoneBits::default();
    for i in 0..10 {
        full.set(i);
    }
    assert!(full.is_complete(10));
    assert!(full.missing(10).is_empty());
}

#[test]
fn blob_desc_roundtrip_32_bytes() {
    let h = Key::derive(Domain::Cell, &[b"hello"]);
    let packed = BlobDesc::packed(h, 42, 1024, 8192);
    assert!(!packed.is_standalone());
    let raw = packed.to_bytes();
    assert_eq!(raw.len(), 32);
    assert_eq!(BlobDesc::from_bytes(&raw).unwrap(), packed);

    let solo = BlobDesc::standalone(h, 5_000_000);
    assert!(solo.is_standalone());
    assert_eq!(BlobDesc::from_bytes(&solo.to_bytes()).unwrap(), solo);
    assert!(BlobDesc::from_bytes(&[0u8; 31]).is_err());
}

#[test]
fn child_end_offsets_maps_parent_to_child_range() {
    let offs = ChildEndOffsets::from_counts(&[2, 0, 5, 1]);
    assert_eq!(offs.slice(0), Some((0, 2)));
    assert_eq!(offs.slice(1), Some((2, 2)));
    assert_eq!(offs.slice(2), Some((2, 7)));
    assert_eq!(offs.slice(3), Some((7, 8)));
    assert_eq!(offs.slice(4), None);
    assert_eq!(offs.total_children(), 8);
}

#[test]
fn del_bitmap_dedups_and_spills_over_4kib() {
    let b = DelBitmap::from_offsets(vec![10, 2, 10, 5]);
    assert_eq!(b.count(), 3);
    assert_eq!(b.contains_inline(2), Some(true));
    assert_eq!(b.contains_inline(3), Some(false));
    assert!(!b.needs_spill());

    let big = DelBitmap::from_offsets((0..1025).collect());
    assert!(big.needs_spill());
}

#[test]
fn commit_path_uses_global_seq_without_epoch() {
    assert_eq!(commit_path(42), "_commits/000000000042.cbor");
    let rec = CommitRecord {
        seq: 42,
        epoch: 3,
        timestamp_ms: 1700000000000,
        ops: vec![CommitOp::EpochFence { new_epoch: 3, holder: "host-a".into() }],
    };
    let json = serde_json::to_vec(&rec).unwrap();
    let back: CommitRecord = serde_json::from_slice(&json).unwrap();
    assert_eq!(back, rec);
}

#[test]
fn group_stats_prunes_f64_and_i64() {
    let s = GroupStats {
        group: Key::derive(Domain::Group, &[b"1"]),
        row_count: 1000,
        min_f64: Some(1.0),
        max_f64: Some(3.8),
        min_i64: Some(10),
        max_i64: Some(50),
        ..Default::default()
    };
    assert!(!s.may_match_f64_gt(4.0));
    assert!(s.may_match_f64_gt(3.5));
    assert!(!s.may_match_i64_eq(5));
    assert!(s.may_match_i64_eq(25));
}
