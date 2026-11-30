//! `libfg_deps_dylib.so`: the third-party crates of `fg-deps` as one Rust dylib. `fg-model` links
//! it in debug builds, so every binary, test and the Python extension links it instead of a static
//! copy of each crate.

pub use fg_deps;
