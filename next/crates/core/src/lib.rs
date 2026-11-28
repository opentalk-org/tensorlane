//! Foundation shared by every Fieldgraph crate: ids, BLAKE3 keys, partitions, errors,
//! config, logging, the node's memory budget, secret sealing.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

mod config;
mod error;
mod hash;
mod ids;
mod logging;
mod memory;
mod partition;
pub mod seal;
pub mod update;

pub use config::{Config, STORE_RTT_FILE, lance_settings, link_speed, save_store_rtt};
pub use error::{Error, Result};
pub use hash::{Hasher, Key, StoredKey};
pub use ids::{SOURCE_COLUMN, SYSTEM_COLUMNS, new_call_id, new_job_id, new_store_id};
pub use logging::init_logging;
pub use memory::{
    Budget, FLOOR_BATCHES, Holder, MEMORY_SETTINGS, MIN_BUFFERS, STORED_WINDOW, headroom,
    machine_cpus, machine_gpus, machine_memory, parse_limit, parse_memory, parse_size,
    thread_stack, tokio_worker_threads,
};
pub use partition::{PART_SPACE, PartitionRange, fragment_class, partition_hash, partition_of};
pub use seal::{seal, unseal};

/// Bytes of one piece of a blob as it is written, read or sent: a larger blob never sits
/// whole in memory (spec 3.26).
pub const BLOB_CHUNK: usize = 8 << 20;
