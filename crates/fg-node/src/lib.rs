//! Node role: the node server and data endpoint (`host`, `serve`), the engine and its drivers,
//! publish, the upload window, the worker process table (`procs`), worker calls and their
//! temporary directories (`tmpdir`), environments (`env`), budgets (`budget`) and GPU handles (`gpu`).

#![recursion_limit = "256"] // a lease future nests lance decoders deeper than 128 levels
mod actor;
mod batcher;
mod bucket;
mod budget;
mod calls;
pub mod cell;
mod chain;
mod column;
mod cutoff;
mod drivers;
pub mod engine;
mod env;
mod env_uv;
mod expand;
mod feed;
mod flight;
mod gpu;
pub mod host;
mod lazy_bucket;
mod loop_run;
mod parents;
pub mod procs;
pub mod publish;
mod range;
mod ranks;
mod records;
mod reuse;
mod scan;
mod serve;
mod sink;
mod slots;
mod stages;
mod stamp;
pub mod storage;
mod tmpdir;
pub mod upload;
mod view_inc;
mod view_tier1;
mod writer;
mod zset;

pub use cell::Stage;
pub use engine::{Lease, Node};
pub use env::Guard;
pub use host::{NodeConfig, check};
pub use procs::Launcher;
pub use zset::warm_ctx;
