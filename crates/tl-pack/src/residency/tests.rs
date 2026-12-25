use super::{Residency, index::Index};
use bytes::Bytes;
use std::time::{Duration, Instant};

fn fill(cache: &Residency, key: &str, pin: bool, body: Bytes, cost_us: u64) {
    let size = body.len() as u64;
    cache.site.access(key, size..=size, pin, Some((body, Duration::from_micros(cost_us)))).unwrap();
}

fn hit(cache: &Residency, key: &str, size: u64) -> Option<Bytes> {
    cache.site.access(key, size..=size, false, None).unwrap()
}

#[test]
fn priority_uses_measured_cost_frequency_and_explicit_pins() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Residency::new(dir.path());
    for (key, pin, cost) in
        [("pin", true, 1), ("expensive", false, 90), ("hot", false, 20), ("cold", false, 30)]
    {
        for _ in 0..2 {
            fill(&cache, key, pin, Bytes::from_static(b"x"), cost);
        }
    }
    for _ in 0..3 {
        hit(&cache, "hot", 1).unwrap();
    }
    assert!(hit(&cache, "cold", 1).is_some());
    cache.site.index.evict(3, 3).unwrap();
    for key in ["hot", "pin", "expensive"] {
        assert!(hit(&cache, key, 1).is_some());
    }
    assert!(hit(&cache, "cold", 1).is_none());
}

#[test]
fn a_first_unpinned_fill_records_interest_and_a_second_admits() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Residency::new(dir.path());
    fill(&cache, "auto", false, Bytes::from_static(b"abc"), 5);
    assert!(hit(&cache, "auto", 3).is_none());
    assert_eq!(cache.site.index.interest().unwrap(), 1);
    fill(&cache, "auto", false, Bytes::from_static(b"abc"), 7);
    assert_eq!(hit(&cache, "auto", 3).as_deref(), Some(&b"abc"[..]));
    // A size outside the requested range is a miss, never a short read.
    assert!(hit(&cache, "auto", 4).is_none());
    let usage = cache.site.index.usage_of("auto").unwrap();
    assert_eq!((usage.uses, usage.restore_us, usage.pin), (3, 6, false));
    // A pinned fill admits at once; a pinned hit pins an admitted entry.
    fill(&cache, "disk", true, Bytes::from_static(b"d"), 1);
    assert!(hit(&cache, "disk", 1).is_some());
    cache.site.access("auto", 3..=3, true, None).unwrap().unwrap();
    assert!(cache.site.index.usage_of("auto").unwrap().pin);
}

#[test]
fn admission_beyond_capacity_never_rescans_cached_bodies() {
    // Regression: eviction ranked entries by reading each body, so every
    // admission past 256 MiB rescanned the cache: 1,000 x 1 MiB values took
    // ~400 s on the second touch. Ranking reads only the usage sidecars.
    let dir = tempfile::tempdir().unwrap();
    // A cache of the previous layout is discarded, not misread.
    std::fs::write(dir.path().join("residency.sqlite"), b"SQLite format 3\0").unwrap();
    let cache = Residency::new(dir.path());
    let body = Bytes::from(vec![3u8; 1 << 20]);
    let started = Instant::now();
    for i in 0..320 {
        let key = format!("k{i}");
        for _ in 0..2 {
            cache
                .site
                .access(&key, 0..=u64::MAX, false, Some((body.clone(), Duration::from_micros(10))))
                .unwrap();
        }
    }
    let elapsed = started.elapsed();
    assert!(!dir.path().join("residency.sqlite").exists());
    let (used, rows) = cache.site.index.bodies().unwrap();
    assert!(used <= 256 << 20 && rows < 320, "eviction keeps the cache bounded: {used} bytes in {rows} rows");
    // Before the fix the 64 admissions past capacity alone took over 10 s.
    assert!(elapsed < Duration::from_secs(10), "admission took {elapsed:?}");
}

#[test]
fn eviction_keeps_the_best_ranked_within_both_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Residency::new(dir.path());
    let body = Bytes::from(vec![1u8; 1024]);
    for i in 0..16 {
        fill(&cache, &format!("p{i}"), i < 2, body.clone(), 1 + i);
        fill(&cache, &format!("p{i}"), false, body.clone(), 1 + i);
    }
    // Within both bounds nothing leaves.
    cache.site.index.evict(16 * 1024, 16).unwrap();
    assert_eq!(cache.site.index.bodies().unwrap(), (16 * 1024, 16));
    cache.site.index.evict(8 * 1024, 16).unwrap();
    assert_eq!(cache.site.index.bodies().unwrap(), (8 * 1024, 8));
    // Pins rank first, then the costliest restores.
    for key in ["p0", "p1", "p15", "p14", "p13", "p12", "p11", "p10"] {
        assert!(hit(&cache, key, 1024).is_some(), "{key}");
    }
    assert!(hit(&cache, "p2", 1024).is_none());
    assert!(cache.site.index.usage_of("p2").is_none());
}

#[test]
fn interest_records_stay_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let cache = Residency::new(dir.path());
    for i in 0..5000 {
        fill(&cache, &format!("i{i}"), false, Bytes::from_static(b"v"), 1);
        if i % 97 == 0 {
            assert!(cache.site.index.interest().unwrap() <= 4096);
        }
    }
    let kept = cache.site.index.interest().unwrap();
    assert!((3840..=4096).contains(&kept), "{kept} interest records");
    // The newest interest survives: its second touch admits it.
    fill(&cache, "i4999", false, Bytes::from_static(b"v"), 1);
    assert!(hit(&cache, "i4999", 1).is_some());
    assert!(cache.site.index.usage_of("i0").is_none());
}

#[test]
fn concurrent_writers_never_expose_a_torn_entry() {
    // Separate handles share no in-process lock, like separate workers.
    let dir = tempfile::tempdir().unwrap();
    let value = |key: usize, round: usize| Bytes::from(vec![(key * 7 + round) as u8; 4096 + key * 512]);
    std::thread::scope(|scope| {
        for writer in 0..6 {
            let path = dir.path().to_owned();
            scope.spawn(move || {
                let cache = Residency::new(&path);
                for round in 0..20 {
                    for key in 0..12 {
                        let name = format!("c{key}");
                        let body = value(key, (round + writer) % 3);
                        let size = body.len() as u64;
                        cache
                            .site
                            .access(
                                &name,
                                size..=size,
                                writer % 2 == 0,
                                Some((body, Duration::from_micros(3))),
                            )
                            .unwrap();
                        if let Some(read) = cache.site.access(&name, size..=size, false, None).unwrap() {
                            // Whatever writer won, the copy is one whole value.
                            assert!((0..3).any(|r| read == value(key, r)), "torn copy of {name}");
                        }
                    }
                }
            });
        }
    });
    let check = Index::new(dir.path());
    let (used, rows) = check.bodies().unwrap();
    assert_eq!(rows, 12);
    assert!(used <= 256 << 20);
    // No temporary file outlives its writer.
    let leftovers = std::fs::read_dir(dir.path().join("residency"))
        .unwrap()
        .filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().starts_with(".tmp-"))
        .count();
    assert_eq!(leftovers, 0);
}

#[test]
fn a_symlinked_root_is_never_followed() {
    let dir = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(elsewhere.path(), dir.path().join("residency")).unwrap();
    let cache = Residency::new(dir.path());
    assert!(cache.site.access("k", 1..=1, true, Some((Bytes::from_static(b"x"), Duration::ZERO))).is_err());
    assert_eq!(std::fs::read_dir(elsewhere.path()).unwrap().count(), 0);
}

#[test]
fn partitions_round_trip_through_the_index() {
    use arrow_array::{Int64Array, RecordBatch};
    let dir = tempfile::tempdir().unwrap();
    let mut cache = Residency::new(dir.path());
    cache.mode = Some(true);
    let batch =
        RecordBatch::try_from_iter([("v", std::sync::Arc::new(Int64Array::from(vec![1, 2, 3])) as _)])
            .unwrap();
    assert!(cache.site.partition("q", true, None).is_none());
    assert!(cache.site.partition("q", true, Some(vec![batch.clone()])).is_none());
    assert_eq!(cache.site.partition("q", true, None), Some(vec![batch]));
}

#[test]
fn from_persist_maps_each_persist_mode() {
    use tl_graph::PersistMode;
    assert_eq!(Residency::from_persist(PersistMode::Disk), Some(true));
    assert_eq!(Residency::from_persist(PersistMode::Auto), Some(false));
    assert_eq!(Residency::from_persist(PersistMode::Stored), Some(false));
    assert_eq!(Residency::from_persist(PersistMode::Ephemeral), None);
}
