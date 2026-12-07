use super::*;

fn dref(id: u64) -> DeviceRef {
    let (dtype, shape, strides) = ("float32".into(), vec![4], vec![1]);
    DeviceRef { id, device: [7; 16], handle: vec![1; 64], offset: 0, len: 16, dtype, shape, strides }
}

#[test]
fn device_refs_route_local_and_copy_otherwise() {
    let pins = Pins::default();
    let (producer, reader, other) = (10, 20, 21);
    pins.add(producer, dref(1));
    pins.add(producer, dref(2));
    for (to, want) in [
        (Reader::Local(reader), Route::Ref(dref(1))),
        (Reader::Local(other), Route::Ref(dref(1))),
        (Reader::Stored, Route::HostCopy),
        (Reader::Remote, Route::HostCopy),
        (Reader::Sql, Route::HostCopy),
    ] {
        assert_eq!(pins.route(1, to).unwrap(), want, "{to:?}");
    }
    assert_eq!(pins.copies(1), 1, "one host copy, shared by every non-local reader");
    assert!(pins.route(99, Reader::Local(reader)).is_err(), "a hit carries no ref: nothing to route");
    // Pins release on the last local release.
    assert_eq!(pins.release(1, reader), None, "another reader still holds it");
    assert_eq!(pins.release(1, other), Some(producer), "the producer frees it");
    assert!(pins.is_empty_of(producer, 1));
    // A reader's death releases what it held.
    assert_eq!(pins.route(2, Reader::Local(reader)).unwrap(), Route::Ref(dref(2)));
    assert_eq!(pins.reader_died(reader), vec![(producer, 2)]);
    // A dead producer turns an unopened ref into a transient error.
    pins.add(producer, dref(3));
    pins.producer_died(producer);
    let err = pins.route(3, Reader::Local(reader)).unwrap_err();
    assert!(matches!(err, Error::Transient(_)), "{err}");
}

#[test]
fn visible_devices_narrow_the_count() {
    assert_eq!(visible(4, None), 4);
    assert_eq!(visible(4, Some("0,2")), 2);
    assert_eq!(visible(4, Some("")), 0);
    assert_eq!(visible(4, Some("-1")), 0);
    assert_eq!(visible(1, Some("GPU-aaaa,GPU-bbbb")), 1, "never more than the machine has");
    // This machine: no CUDA device makes the CUDA tests (test_gpu.py) skip.
    let _ = count();
}

#[test]
fn idle_timeout_resolves_gpu_and_cpu_workers() {
    let base = Duration::from_secs(60);
    assert_eq!(resolve_idle_timeout(base, false, None, None), Duration::from_secs(60));
    assert_eq!(resolve_idle_timeout(base, true, None, None), Duration::from_millis(DEFAULT_GPU_IDLE_MS));
    assert_eq!(resolve_idle_timeout(base, true, None, Some("5000")), Duration::from_secs(5));
    assert_eq!(resolve_idle_timeout(base, true, None, Some("0")), Duration::ZERO);
    assert_eq!(resolve_idle_timeout(base, false, None, Some("5000")), Duration::from_secs(60));
    assert_eq!(resolve_idle_timeout(base, false, Some("30000"), None), Duration::from_secs(30));
    assert_eq!(resolve_idle_timeout(base, true, Some("3000"), None), Duration::from_secs(3));
    assert_eq!(
        resolve_idle_timeout(base, true, Some("120000"), None),
        Duration::from_millis(DEFAULT_GPU_IDLE_MS)
    );
    assert_eq!(resolve_idle_timeout(base, true, Some("3000"), Some("45000")), Duration::from_secs(45));
    assert_eq!(resolve_idle_timeout(base, false, Some("bad"), None), Duration::from_secs(60));
    assert_eq!(resolve_idle_timeout(base, true, None, Some("")), Duration::from_millis(DEFAULT_GPU_IDLE_MS));
}

impl Pins {
    fn is_empty_of(&self, producer: u32, id: u64) -> bool {
        !self.0.lock().unwrap().get(&id).is_some_and(|p| p.producer == producer)
    }
}
