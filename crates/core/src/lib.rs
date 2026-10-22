//! Foundation shared by every Fieldgraph crate: ids, BLAKE3 keys, partitions, errors,
//! config, logging.

mod config;
mod error;
mod hash;
mod ids;
mod logging;
mod partition;

pub use config::{Config, QueueBound};
pub use error::{Error, Result};
pub use hash::{Hasher, Key};
pub use ids::{SYSTEM_COLUMNS, new_call_id, new_job_id};
pub use logging::init_logging;
pub use partition::{PART_SPACE, PartitionRange, partition_hash, partition_of};
