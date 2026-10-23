//! Scale-out (design §7): the writes a commit consists of, and the per-machine commit logs node runtimes write instead of
//! committing to Lance themselves. The coordinator registers each log under the lease
//! generations it carries (fencing) and builds the Lance versions from it.

mod log;
mod write;

pub use log::{
    Built, LOG_DIR, LogEntry, LogFooter, read_entries, read_footer, seal_log, write_log,
};
pub use write::{Applied, Rows, Write, apply, batch_bytes, prepare};
