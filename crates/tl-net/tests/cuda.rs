//! CUDA IPC references round-trip in Arrow field metadata and never
//! cross a host-only boundary silently.
use std::collections::HashMap;
use tl_net::{CUDA_DEVICE, CUDA_HOST, CUDA_REFERENCE, CudaRef, cuda_host_backed};

fn exported() -> CudaRef {
    CudaRef { reference: u64::MAX, device: "GPU-8a4f".into(), host: "boot-1".into() }
}

#[test]
fn reference_round_trips_beside_tensor_metadata() {
    let mut metadata = HashMap::from([("tl.tensor".to_owned(), "[2,3]".to_owned())]);
    assert_eq!(CudaRef::decode(&metadata).unwrap(), None);
    exported().encode(&mut metadata);
    assert_eq!(metadata[CUDA_REFERENCE], u64::MAX.to_string());
    assert_eq!(CudaRef::decode(&metadata).unwrap(), Some(exported()));
    assert_eq!(metadata["tl.tensor"], "[2,3]");
}

#[test]
fn partial_or_malformed_references_fail() {
    let mut metadata = HashMap::new();
    exported().encode(&mut metadata);
    for key in [CUDA_REFERENCE, CUDA_DEVICE, CUDA_HOST] {
        let mut partial = metadata.clone();
        partial.remove(key);
        assert!(CudaRef::decode(&partial).is_err(), "{key}");
        partial.insert(key.into(), String::new());
        assert!(CudaRef::decode(&partial).is_err(), "empty {key}");
    }
    for value in ["0", "-1", "0x10", " 1", "18446744073709551616"] {
        let mut bad = metadata.clone();
        bad.insert(CUDA_REFERENCE.into(), value.into());
        assert!(CudaRef::decode(&bad).is_err(), "{value}");
    }
}

#[test]
fn host_only_boundaries_reject_device_references() {
    let host = HashMap::from([("tl.tensor".to_owned(), "[2]".to_owned())]);
    let mut device = HashMap::new();
    exported().encode(&mut device);
    assert!(cuda_host_backed([&host, &host]).is_ok());
    assert!(cuda_host_backed(std::iter::empty()).is_ok());
    let error = cuda_host_backed([&host, &device]).unwrap_err().to_string();
    assert!(error.contains("host-backed"), "{error}");
    let mut partial = device.clone();
    partial.remove(CUDA_HOST);
    assert!(cuda_host_backed([&partial]).is_err());
}
