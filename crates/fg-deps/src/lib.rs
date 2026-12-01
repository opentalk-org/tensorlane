//! The third-party crates of the workspace, in one crate that `fg-deps-dylib` links into a Rust
//! dylib for debug builds. No feature logic.

pub use arrow_array;
pub use arrow_buffer;
pub use arrow_ipc;
pub use arrow_json;
pub use arrow_row;
pub use arrow_schema;
pub use arrow_select;
pub use async_trait;
pub use base64;
pub use blake3;
pub use bytes;
pub use chacha20poly1305;
pub use clap;
#[cfg(feature = "fuse")]
pub use fuser;
pub use futures;
pub use lance;
pub use lance_core;
pub use lance_encoding;
pub use lance_file;
pub use lance_io;
pub use lance_table;
pub use libc;
pub use object_store;
pub use rcgen;
pub use reqwest;
pub use rustls;
pub use serde;
pub use serde_json;
pub use sha2;
pub use socket2;
pub use sqlx;
pub use tempfile;
pub use thiserror;
pub use tokio;
pub use tokio_rustls;
pub use url;
pub use zstd;

/// Sets SQLite's commit hook. Non-generic so the C symbol links inside the debug dylib, which
/// does not export bundled SQLite's C symbols to its users (sqlx's `set_commit_hook` is generic).
pub fn set_commit_hook(h: &mut sqlx::sqlite::LockedSqliteHandle<'_>, f: Box<dyn FnMut() -> bool + Send>) {
    h.set_commit_hook(f);
}
