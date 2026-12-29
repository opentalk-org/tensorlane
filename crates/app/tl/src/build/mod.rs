//! What turns the source of an operation into a process: a Python environment, or a Rust executable.
pub mod python;
mod rust;

pub use rust::binary;
