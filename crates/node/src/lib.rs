//! Workers (design §3.8, §7): worker definitions placed on machines, their environments
//! (uv lockfiles built once per machine, `docker://` images), the deployment modes
//! `process`, `docker` and `k3s`, restarts of crashed workers, and `fg node`, the node
//! runtime that hosts them and routes batches to them.

#![recursion_limit = "256"]

pub mod batching;
mod budget;
mod bundle;
pub mod check;
mod commit_log;
mod docker;
mod env;
pub mod execution;
mod http;
mod image;
mod kube;
mod launch;
mod node;
mod pool;
mod wait;

pub use env::cache_root;
pub use launch::Mode;
pub use node::{NodeHost, NodeOptions};
