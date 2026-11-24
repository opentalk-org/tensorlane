//! Scale-out (design §7): the writes a commit consists of, and the per-machine commit logs node runtimes write instead of
//! committing to Lance themselves. The coordinator registers each log under the lease
//! generations it carries (fencing) and builds the Lance versions from it.

mod log;
mod write;

pub use log::{
    Built, LOG_DIR, LogEntry, LogFooter, encode_log, parse_log, read_entries, read_footer,
    read_log, seal_log, write_log,
};
pub use write::{
    Applied, Done, Mark, Rows, Write, apply, batch_bytes, built_marks, cell_columns,
    marks_property, prepare,
};
