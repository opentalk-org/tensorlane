//! Op keys, cell keys and call seeds. Python computes the same keys (golden: `testdata/keys.jsonl`).
//!
//! - `op_key = Key::derive(Op, [code, lock, shape])`: the walker's code digest (reached code,
//!   constants, init arguments), the worker lockfile digest and the op shape metadata, each opaque
//!   bytes from the client. Placement options never enter.
//! - `cell_key = Key::derive(Cell, [op_key, constants, arg_0, …, arg_n])`: the call-site constants
//!   and argument kinds as one opaque digest, then the hash of each argument value read.
//! - `seed(key)`: the first 8 bytes, little-endian, of `BLAKE3("fg-seed" ‖ key)`, unframed. A row
//!   call is seeded by its cell key, a chain by its call key and then by each closed link's key.

use fg_model::key::{Domain, Key};

pub fn op_key(code: &[u8], lock: &[u8], shape: &[u8]) -> Key {
    Key::derive(Domain::Op, &[code, lock, shape])
}

pub fn cell_key(op_key: &Key, constants: &[u8], args: &[Key]) -> Key {
    let parts = [&op_key.0[..], constants].into_iter();
    let parts: Vec<&[u8]> = parts.chain(args.iter().map(|a| &a.0[..])).collect();
    Key::derive(Domain::Cell, &parts)
}

pub fn seed(key: &Key) -> u64 {
    let hash = blake3::Hasher::new()
        .update(b"fg-seed")
        .update(&key.0)
        .finalize();
    u64::from_le_bytes(hash.as_bytes()[..8].try_into().unwrap())
}

#[cfg(test)]
mod tests;
