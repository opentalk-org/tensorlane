//! Sealed secrets (ChaCha20-Poly1305). Owner: S-cat.

use fg_model::Result;
pub fn seal(_key: &[u8; 32], _plain: &[u8]) -> Vec<u8> {
    todo!("S-cat")
}

pub fn unseal(_key: &[u8; 32], _sealed: &[u8]) -> Result<Vec<u8>> {
    todo!("S-cat")
}
