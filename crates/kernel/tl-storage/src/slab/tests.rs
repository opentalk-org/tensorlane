use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use tempfile::TempDir;
use tl_core::raw_hash;
use tl_run::StoreId;

use super::*;
use crate::span::Expected;

const SEGMENT: usize = 64 << 10;

pub(super) fn config(dir: &TempDir, segments: usize) -> SlabConfig {
    SlabConfig {
        dir: dir.path().into(),
        store_id: StoreId("store".into()),
        max_bytes: (segments * SEGMENT) as u64,
        ring_files: 4,
        segment_bytes: SEGMENT,
    }
}

pub(super) fn open(dir: &TempDir, segments: usize) -> Slab {
    Slab::open(&config(dir, segments)).unwrap().unwrap()
}

/// A distinct value and its span.
pub(super) fn value(id: usize, len: usize) -> (Span, Vec<u8>) {
    let mut data = vec![0; len];
    blake3::Hasher::new().update(&id.to_le_bytes()).finalize_xof().fill(&mut data);
    let expected = Expected::Full(raw_hash(&data));
    (Span { origin: 0, key: format!("packs/s/{id}.pk"), offset: 64, len, expected }, data)
}

pub(super) fn admit(slab: &Slab, (span, data): &(Span, Vec<u8>), tier: SlabTier) {
    slab.admit(span, data, raw_hash(data), tier);
}

pub(super) fn cached(slab: &Slab, (span, data): &(Span, Vec<u8>)) -> bool {
    let found = slab.get(span, SlabTier::Demand);
    assert!(found.as_ref().is_none_or(|found| found == data));
    found.is_some()
}

#[test]
fn tiers_decide_admission() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 8);
    let (temp, auto, disk) = (value(0, 100), value(1, 100), value(2, 100));
    for _ in 0..3 {
        admit(&slab, &temp, SlabTier::Bypass);
    }
    assert!(!cached(&slab, &temp));
    admit(&slab, &auto, SlabTier::Demand);
    assert!(!cached(&slab, &auto));
    admit(&slab, &auto, SlabTier::Demand);
    assert!(cached(&slab, &auto));
    admit(&slab, &disk, SlabTier::Pin);
    assert!(cached(&slab, &disk));
    assert!(slab.get(&disk.0, SlabTier::Bypass).is_none());
}

#[test]
fn a_value_larger_than_a_segment_is_cached_in_pieces() {
    let dir = tempfile::tempdir().unwrap();
    let large = value(0, 3 * SEGMENT + 17);
    let slab = open(&dir, 8);
    admit(&slab, &large, SlabTier::Pin);
    assert!(cached(&slab, &large));
    drop(slab);
    assert!(cached(&open(&dir, 8), &large));
}

#[test]
fn wrapping_keeps_pinned_and_recently_read_values() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 6);
    let (pinned, hot, cold) = (value(0, 5000), value(1, 5000), value(2, 5000));
    admit(&slab, &pinned, SlabTier::Pin);
    for value in [&hot, &cold] {
        admit(&slab, value, SlabTier::Demand);
        admit(&slab, value, SlabTier::Demand);
    }
    for id in 10..210 {
        let filler = value(id, 5000);
        admit(&slab, &filler, SlabTier::Demand);
        admit(&slab, &filler, SlabTier::Demand);
        assert!(cached(&slab, &hot), "{id}");
    }
    assert!(cached(&slab, &pinned));
    assert!(!cached(&slab, &cold));
}

#[test]
fn pins_beyond_the_capacity_still_leave_room() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 4);
    for id in 0..100 {
        let next = value(id, if id % 3 == 0 { slab.ring.capacity() } else { 20_000 });
        admit(&slab, &next, SlabTier::Pin);
        assert!(cached(&slab, &next), "{id}");
    }
}

#[test]
fn the_writer_skips_a_segment_with_a_reader() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 4);
    let held = value(0, 1000);
    admit(&slab, &held, SlabTier::Pin);
    let (key, _) = slab.pieces(&held.0).next().unwrap();
    let slot = slab.index.peek(key, 1000).unwrap();
    let pin = slab.ring.pin(slot.segment, slot.generation).unwrap();
    for id in 1..300 {
        admit(&slab, &value(id, 9000), SlabTier::Pin);
        let mut data = vec![0; 1000];
        slab.ring.read(slot.segment, slot.offset as usize, &mut data).unwrap();
        assert_eq!(data, held.1);
    }
    assert_eq!(slab.ring.generation(slot.segment), slot.generation);
    // Every refused attempt left the entry in the index.
    assert!(slab.ring.claim(slot.segment, u64::MAX).is_none());
    assert_eq!(slab.ring.generation(slot.segment), slot.generation);
    assert!(cached(&slab, &held));
    drop(pin);
    for id in 300..600 {
        admit(&slab, &value(id, 9000), SlabTier::Pin);
    }
    assert_ne!(slab.ring.generation(slot.segment), slot.generation);
    assert!(slab.ring.pin(slot.segment, slot.generation).is_none());

    let pins: Vec<_> = (0..4).map(|i| slab.ring.pin(i, slab.ring.generation(i)).unwrap()).collect();
    let refused: Vec<_> = (600..620).map(|id| value(id, 9000)).collect();
    refused.iter().for_each(|value| admit(&slab, value, SlabTier::Pin));
    assert!(!cached(&slab, &refused[19]));
    drop(pins);
    admit(&slab, &refused[19], SlabTier::Pin);
    assert!(cached(&slab, &refused[19]));
}

#[test]
fn concurrent_readers_never_see_torn_values() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 4);
    let values: Vec<_> = (0..64).map(|id| value(id, 12_000 + id)).collect();
    let (done, hits) = (AtomicBool::new(false), AtomicUsize::new(0));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    let (span, data) = &values[fastrand::usize(..values.len())];
                    // Below the content check, which would hide a race.
                    if let Some((found, _)) = slab.assemble(span, SlabTier::Demand) {
                        assert_eq!(found, data[..]);
                        hits.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        for _ in 0..20_000 {
            let (span, data) = &values[fastrand::usize(..values.len())];
            slab.admit(span, data, raw_hash(data), SlabTier::Pin);
        }
        done.store(true, Ordering::Relaxed);
    });
    assert!(hits.load(Ordering::Relaxed) > 1000);
    assert!(slab.ring.generation(0) > 100, "the ring wrapped {} times", slab.ring.generation(0) / 4);
}

#[test]
fn a_restart_restores_committed_segments_only() {
    let dir = tempfile::tempdir().unwrap();
    let values: Vec<_> = (0..20).map(|id| value(id, 15_000)).collect();
    let slab = open(&dir, 8);
    values.iter().for_each(|value| admit(&slab, value, SlabTier::Pin));
    let newest = slab.ring.generation(4);
    // A crash skips the commit on drop. Four values fill a segment.
    slab.writer.lock().unwrap().take();
    drop(slab);
    let slab = open(&dir, 8);
    let alive: Vec<_> = values.iter().map(|value| cached(&slab, value)).collect();
    assert_eq!(alive, [[true; 16].as_slice(), &[false; 4]].concat());

    // The writer continues after the newest segment. A damaged table loses its own segment.
    admit(&slab, &value(99, 100), SlabTier::Pin);
    assert_eq!(slab.ring.generation(4), newest);
    slab.ring.write(1, slab.ring.capacity() + 50, b"torn").unwrap();
    drop(slab);
    let slab = open(&dir, 8);
    let alive: Vec<_> = values.iter().map(|value| cached(&slab, value)).collect();
    assert_eq!(alive, [[true; 4].as_slice(), &[false; 4], &[true; 8], &[false; 4]].concat());
    assert!(cached(&slab, &value(99, 100)));
}

#[test]
fn damaged_values_are_misses_and_can_be_admitted_again() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 4);
    let value = value(0, 1000);
    admit(&slab, &value, SlabTier::Pin);
    slab.ring.write(0, 500, b"flip").unwrap();
    assert!(!cached(&slab, &value));
    admit(&slab, &value, SlabTier::Pin);
    assert!(cached(&slab, &value));
}

#[test]
fn a_second_process_reads_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let old = value(0, 40_000);
    let first = open(&dir, 4);
    admit(&first, &old, SlabTier::Pin);
    first.writer.lock().unwrap().as_mut().unwrap().commit(&first.ring).unwrap();

    let second = open(&dir, 4);
    assert!(second.writer.lock().unwrap().is_none());
    assert!(cached(&second, &old));
    let new = value(1, 40_000);
    admit(&second, &new, SlabTier::Pin);
    assert!(!cached(&second, &new));
    // The writer knows nothing of the reader in the other process. The content check protects it.
    for id in 2..12 {
        admit(&first, &value(id, 50_000), SlabTier::Demand);
        admit(&first, &value(id, 50_000), SlabTier::Demand);
    }
    assert!(!cached(&second, &old));
    drop(first);
    drop(second);
    assert!(open(&dir, 4).writer.lock().unwrap().is_some());
}

#[test]
fn rejects_unusable_settings() {
    let dir = tempfile::tempdir().unwrap();
    let good = config(&dir, 4);
    assert!(Slab::open(&SlabConfig { max_bytes: 0, ..good.clone() }).unwrap().is_none());
    let bad = [
        SlabConfig { ring_files: 0, ..good.clone() },
        SlabConfig { segment_bytes: 0, ..good.clone() },
        SlabConfig { segment_bytes: 4096, ..good.clone() },
        SlabConfig { segment_bytes: SEGMENT + 1, ..good.clone() },
        SlabConfig { max_bytes: SEGMENT as u64, ..good.clone() },
        SlabConfig { store_id: StoreId("../x".into()), ..good.clone() },
        SlabConfig { store_id: StoreId("a/b".into()), ..good.clone() },
        SlabConfig { store_id: StoreId(String::new()), ..good },
    ];
    for config in bad {
        assert!(Slab::open(&config).is_err(), "{config:?}");
    }
}

#[test]
fn reads_are_aligned_for_vectorized_use() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 8);
    for (id, len) in [1, 63, 1000, SEGMENT, 2 * SEGMENT + 17].into_iter().enumerate() {
        let value = value(id, len);
        admit(&slab, &value, SlabTier::Pin);
        let found = slab.get(&value.0, SlabTier::Demand).unwrap();
        assert_eq!((found.as_ptr() as usize % 64, &found[..]), (0, &value.1[..]));
        let (range, piece) = slab.get_piece(&value.0, len - 1).unwrap();
        assert_eq!((piece.as_ptr() as usize % 64, &piece[..]), (0, &value.1[range]));
    }
}

#[test]
fn a_value_above_half_the_slab_is_not_admitted() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 8);
    let small = value(0, 1000);
    admit(&slab, &small, SlabTier::Pin);
    let half = 4 * slab.ring.capacity();
    let (large, fits) = (value(1, half + 1), value(2, half));
    admit(&slab, &large, SlabTier::Pin);
    assert!(!cached(&slab, &large));
    assert_eq!(slab.ring.generation(1), 0);
    admit(&slab, &fits, SlabTier::Pin);
    assert!(cached(&slab, &fits) && cached(&slab, &small));
}

#[test]
fn pins_survive_a_restart_and_a_wrap() {
    let dir = tempfile::tempdir().unwrap();
    // More than half a segment.
    let (pinned, plain) = (value(0, 40_000), value(1, 10_000));
    let slab = open(&dir, 4);
    admit(&slab, &pinned, SlabTier::Pin);
    admit(&slab, &plain, SlabTier::Demand);
    admit(&slab, &plain, SlabTier::Demand);
    drop(slab);
    let slab = open(&dir, 4);
    for id in 10..100 {
        let filler = value(id, 5000);
        admit(&slab, &filler, SlabTier::Demand);
        admit(&slab, &filler, SlabTier::Demand);
    }
    assert!(slab.ring.generation(0) > 4);
    assert!(cached(&slab, &pinned) && !cached(&slab, &plain));
}

#[test]
fn a_smaller_slab_keeps_exactly_its_segments() {
    let dir = tempfile::tempdir().unwrap();
    let slab = open(&dir, 12);
    (0..12).for_each(|segment| slab.ring.clear_toc(segment).unwrap());
    drop(slab);
    drop(open(&dir, 6));
    let len = |i| std::fs::metadata(dir.path().join(format!("store/slab_{i}.bin"))).unwrap().len();
    assert_eq!([0, 1, 2, 3].map(len), [2, 2, 1, 1].map(|segments| segments * SEGMENT as u64));
}

/// `cargo test --release -p tl-storage -- --ignored --nocapture rebuild`
#[test]
#[ignore = "measurement"]
fn rebuild_time_of_a_full_48_gib_slab() {
    let dir = tempfile::tempdir().unwrap();
    let segment_bytes = 4 << 20;
    let config = SlabConfig { max_bytes: 48 << 30, segment_bytes, ..config(&dir, 4) };
    let slab = Slab::open(&config).unwrap().unwrap();
    for segment in 0..slab.ring.segments() {
        let entry = |i: usize| {
            let hash = raw_hash(&(segment * TOC_ENTRIES + i).to_le_bytes());
            toc::TocEntry { key: low64(&hash), offset: 0, len: 1, hash, pinned: false }
        };
        let entries: Vec<_> = (0..TOC_ENTRIES).map(entry).collect();
        slab.ring.write_toc(segment, segment as u64 + 1, &entries).unwrap();
    }
    drop(slab);
    let start = Instant::now();
    let slab = Slab::open(&config).unwrap().unwrap();
    println!("{} segments in {:?}", slab.ring.segments(), start.elapsed());
}
