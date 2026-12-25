//! Compatible GPU tensors cross a process boundary as `uint64` CUDA IPC
//! references in Arrow field metadata. The exporting runtime keeps the device
//! allocation alive until the consumer releases the reference. A reference
//! is valid only within one boot of one host, for the same user and a device
//! visible to both processes. Storage, TLS peers and relays need host-backed
//! values. The producer must choose that fallback explicitly. Transport never
//! strips a reference or copies device memory on its own.
use std::collections::HashMap;
use tl_core::{Result, invalid};

pub const REFERENCE: &str = "tl.cuda_ipc";
pub const DEVICE: &str = "tl.cuda_device";
pub const HOST: &str = "tl.cuda_host";

/// One exported allocation. `device` is the stable GPU UUID, never an
/// ordinal, because CUDA_VISIBLE_DEVICES renumbers devices per process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CudaRef {
    pub reference: u64,
    pub device: String,
    pub host: String,
}

impl CudaRef {
    /// None for a host-backed field. A partial or malformed reference fails.
    pub fn decode(metadata: &HashMap<String, String>) -> Result<Option<Self>> {
        let parts = [REFERENCE, DEVICE, HOST].map(|key| metadata.get(key));
        let [Some(reference), Some(device), Some(host)] = parts else {
            if parts.iter().any(Option::is_some) {
                return Err(invalid("incomplete CUDA IPC reference"));
            }
            return Ok(None);
        };
        let reference = reference.parse().map_err(|_| invalid("invalid CUDA IPC reference"))?;
        if reference == 0 || device.is_empty() || host.is_empty() {
            return Err(invalid("invalid CUDA IPC reference"));
        }
        Ok(Some(Self { reference, device: device.clone(), host: host.clone() }))
    }

    pub fn encode(&self, metadata: &mut HashMap<String, String>) {
        metadata.insert(REFERENCE.into(), self.reference.to_string());
        metadata.insert(DEVICE.into(), self.device.clone());
        metadata.insert(HOST.into(), self.host.clone());
    }
}

/// Storage, TLS peers and relays carry host values only. The producer
/// must choose the host-backed fallback before the value reaches them.
pub fn host_backed<'a>(fields: impl IntoIterator<Item = &'a HashMap<String, String>>) -> Result<()> {
    for metadata in fields {
        if CudaRef::decode(metadata)?.is_some() {
            return Err(invalid("a CUDA IPC reference cannot leave its host; return a host-backed tensor"));
        }
    }
    Ok(())
}
