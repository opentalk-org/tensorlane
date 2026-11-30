//! Node role: the engine and its Cell driver, publish, the upload window and the worker process
//! table with its launcher table by language tag (MVP 1: 1→1 ops). Range driver, feeds and GPU
//! handles come with later MVPs.

pub mod cell;
pub mod engine;
pub mod procs;
pub mod publish;
pub mod upload;

pub use cell::Stage;
pub use engine::{Lease, Node};
pub use procs::Launcher;
