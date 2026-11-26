//! fg-node (plan/spec.md §7). Locks are `parking_lot`, never held across `.await` (7.25).
#![recursion_limit = "256"]
pub mod batching;
mod budget;
mod bundle;
pub mod check;
mod docker;
mod env;
pub mod execution;
mod host;
mod http;
mod image;
mod kube;
mod launch;
mod peers;
pub mod pool;
mod processes;
mod wait;
pub use env::cache_root;
pub use host::{NodeHost, NodeOptions};
pub use launch::Mode;
