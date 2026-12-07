//! GPU handles (core-model §5 "Zero-copy handoff and GPU handles"). A producer worker sends each
//! CUDA tensor as a `DeviceRef` before the batch whose column holds its id. The node pins the ref
//! for its producer and routes it: a reader worker on this machine gets the ref and opens it on
//! the same device; a stored cell, a reader on another machine and SQL get one host copy, made
//! once by the producer and shared. The producer keeps the tensor until its last local reader
//! releases it (on call end, stream close or the reader's death). A ref whose producer died
//! before a reader opened it fails that reader's call as transient; the retry reads the committed
//! cell or recomputes it. Hits never carry refs. The CUDA IPC open itself is in the worker's codec.

use fg_model::wire::DeviceRef;
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::time::Duration;

/// Default idle-eviction window for GPU workers so VRAM is reclaimed between sequential models.
pub(crate) const DEFAULT_GPU_IDLE_MS: u64 = 15_000;

/// Who reads a device column.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(not(test), expect(dead_code, reason = "CUDA IPC, P codec"))]
pub(crate) enum Reader {
    /// A worker process on this machine.
    Local(u32),
    Stored,
    Remote,
    Sql,
}

/// What a reader gets.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum Route {
    Ref(DeviceRef),
    /// The producer's one host copy of the value.
    HostCopy,
}

struct Pin {
    producer: u32,
    device: DeviceRef,
    readers: BTreeSet<u32>,
    /// A host copy was asked for.
    copied: bool,
    /// The producer died; the ref can no longer be opened.
    dead: bool,
}

/// The device refs this node routes, by id.
#[derive(Default)]
#[cfg_attr(not(test), expect(dead_code, reason = "CUDA IPC, P codec"))]
pub(crate) struct Pins(Mutex<BTreeMap<u64, Pin>>);

#[cfg_attr(not(test), expect(dead_code, reason = "CUDA IPC, P codec"))]
impl Pins {
    /// A `Device` message from `producer`.
    pub(crate) fn add(&self, producer: u32, device: DeviceRef) {
        let pin = Pin { producer, device, readers: BTreeSet::new(), copied: false, dead: false };
        self.0.lock().unwrap().insert(pin.device.id, pin);
    }

    pub(crate) fn route(&self, id: u64, reader: Reader) -> Result<Route> {
        let mut pins = self.0.lock().unwrap();
        let pin = pins.get_mut(&id).ok_or_else(|| Error::NotFound(format!("device ref {id}")))?;
        match reader {
            Reader::Local(_) if pin.dead => {
                pins.remove(&id);
                Err(Error::Transient(format!("the producer of device ref {id} died before it was opened")))
            }
            Reader::Local(pid) => {
                pin.readers.insert(pid);
                Ok(Route::Ref(pin.device.clone()))
            }
            Reader::Stored | Reader::Remote | Reader::Sql => {
                pin.copied = true;
                Ok(Route::HostCopy)
            }
        }
    }

    /// Host copies the producer makes of `id`: one at most.
    pub(crate) fn copies(&self, id: u64) -> usize {
        self.0.lock().unwrap().get(&id).is_some_and(|p| p.copied) as usize
    }

    /// `reader` sent `Release(id)`. Returns the producer to tell when that was the last reader.
    pub(crate) fn release(&self, id: u64, reader: u32) -> Option<u32> {
        let mut pins = self.0.lock().unwrap();
        let pin = pins.get_mut(&id)?;
        pin.readers.remove(&reader);
        match pin.readers.is_empty() {
            true => pins.remove(&id).map(|p| p.producer),
            false => None,
        }
    }

    /// Releases every ref `reader` held; returns `(producer, id)` of those now free.
    pub(crate) fn reader_died(&self, reader: u32) -> Vec<(u32, u64)> {
        let held: Vec<u64> = {
            let pins = self.0.lock().unwrap();
            pins.iter().filter(|(_, p)| p.readers.contains(&reader)).map(|(id, _)| *id).collect()
        };
        held.into_iter().filter_map(|id| Some((self.release(id, reader)?, id))).collect()
    }

    /// Marks the refs of a dead producer: opened ones stay readable until released (the reader
    /// already holds the memory), unopened ones fail.
    pub(crate) fn producer_died(&self, producer: u32) {
        let mut pins = self.0.lock().unwrap();
        pins.values_mut().filter(|p| p.producer == producer).for_each(|p| p.dead = true);
    }
}

/// The CUDA devices this node may use: the driver's, narrowed by `CUDA_VISIBLE_DEVICES`.
pub(crate) fn count() -> u32 {
    let gpus = std::fs::read_dir("/proc/driver/nvidia/gpus").map_or(0, |d| d.count() as u32);
    visible(gpus, std::env::var("CUDA_VISIBLE_DEVICES").ok().as_deref())
}

fn visible(gpus: u32, mask: Option<&str>) -> u32 {
    let Some(mask) = mask else { return gpus };
    // CUDA stops at the first invalid entry, such as "-1".
    let valid = mask.split(',').map(str::trim).take_while(|d| !d.is_empty() && !d.starts_with('-'));
    (valid.count() as u32).min(gpus)
}

/// Effective idle timeout for a pooled worker, honoring `FG_GPU_WORKER_IDLE_MS` (for GPU workers)
/// and `FG_WORKER_IDLE_MS` (for all workers).
pub(crate) fn idle_timeout(base: Duration, gpu: bool) -> Duration {
    let worker = std::env::var("FG_WORKER_IDLE_MS").ok();
    let gpu_env = std::env::var("FG_GPU_WORKER_IDLE_MS").ok();
    resolve_idle_timeout(base, gpu, worker.as_deref(), gpu_env.as_deref())
}

fn resolve_idle_timeout(
    base: Duration,
    gpu: bool,
    worker_ms: Option<&str>,
    gpu_ms: Option<&str>,
) -> Duration {
    let parse = |s: Option<&str>| s.and_then(|v| v.trim().parse::<u64>().ok()).map(Duration::from_millis);
    let general = parse(worker_ms).unwrap_or(base);
    if gpu {
        parse(gpu_ms).unwrap_or_else(|| general.min(Duration::from_millis(DEFAULT_GPU_IDLE_MS)))
    } else {
        general
    }
}

#[cfg(test)]
#[path = "tests/gpu.rs"]
mod tests;
