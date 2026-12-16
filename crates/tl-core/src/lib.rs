//! Common errors, hashing, ordered collections and repository path validation.
#![forbid(unsafe_code)]
mod error;

pub use error::{Error, Result, invalid, repo_path, runtime};
pub use std::collections::{BTreeMap as Map, BTreeSet as Set};

pub type Hash = String;

/// Domain separation and length prefixes prevent slot and value boundary collisions.
pub fn digest(domain: &str, values: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hash {
    let mut hash = blake3::Hasher::new_derive_key("org.tensorlane.v1");
    let mut add = |b: &[u8]| {
        hash.update(&(b.len() as u64).to_le_bytes());
        hash.update(b);
    };
    add(domain.as_bytes());
    for v in values {
        add(v.as_ref());
    }
    hash.finalize().to_hex().to_string()
}
