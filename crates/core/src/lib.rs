//! Foundation shared by every Fieldgraph crate: ids, BLAKE3 keys, errors, config, logging.

mod config;
mod error;
mod hash;
mod ids;
mod logging;

pub use config::Config;
pub use error::{Error, Result};
pub use hash::{Hasher, Key};
pub use ids::{new_call_id, new_job_id, SYSTEM_COLUMNS};
pub use logging::init_logging;
