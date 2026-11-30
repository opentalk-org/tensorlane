//! Sealed secrets: ChaCha20-Poly1305 under the cluster key, a fresh random 12-byte nonce first,
//! then the cipher text and its tag. Opening fails on any changed byte or another key.

use chacha20poly1305::aead::{Aead, AeadCore, KeyInit, OsRng};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use fg_model::{Error, Result};

const NONCE: usize = 12;

pub fn seal(key: &[u8; 32], plain: &[u8]) -> Vec<u8> {
    let cipher = ChaCha20Poly1305::new(key.into());
    let nonce = ChaCha20Poly1305::generate_nonce(&mut OsRng);
    let sealed = cipher.encrypt(&nonce, plain).expect("in-memory encryption cannot fail");
    [nonce.as_slice(), &sealed].concat()
}

pub fn unseal(key: &[u8; 32], sealed: &[u8]) -> Result<Vec<u8>> {
    let refused = || Error::Denied("sealed secret does not open with this key".into());
    let (nonce, body) = sealed.split_at_checked(NONCE).ok_or_else(refused)?;
    let cipher = ChaCha20Poly1305::new(key.into());
    cipher.decrypt(Nonce::from_slice(nonce), body).map_err(|_| refused())
}

#[cfg(test)]
#[path = "tests/seal.rs"]
mod tests;
