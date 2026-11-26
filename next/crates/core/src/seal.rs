//! Secret sealing (spec 6.47): a random nonce, a BLAKE3 keyed XOF as the keystream, and a
//! BLAKE3 keyed MAC over name, nonce and ciphertext. The coordinator seals at rest with its
//! own key and per lease with the node's `seal_key`; key loading stays in the coordinator.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{Error, Result};

/// Default location of the 32-byte sealing key (`FG_SECRET_KEY_FILE`, else
/// `$XDG_CONFIG_HOME/fieldgraph/secret.key` / `~/.config/fieldgraph/secret.key`).
pub fn default_key_path() -> PathBuf {
    if let Some(p) = std::env::var_os("FG_SECRET_KEY_FILE") {
        return PathBuf::from(p);
    }
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(|| PathBuf::from("."));
    config.join("fieldgraph").join("secret.key")
}

/// Loads a 32-byte key from `path`, creating it atomically (mode 0600) on first use.
pub fn load_or_create_key(path: &Path) -> Result<[u8; 32]> {
    match std::fs::read(path) {
        Ok(bytes) => bytes
            .try_into()
            .map_err(|_| Error::Catalog(format!("{} is not a 32-byte secret key", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let mut key = [0u8; 32];
            std::fs::File::open("/dev/urandom")?.read_exact(&mut key)?;
            if let Some(dir) = path.parent() {
                std::fs::create_dir_all(dir)?;
            }
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
            match opts.open(path) {
                Ok(mut f) => std::io::Write::write_all(&mut f, &key)
                    .map(|()| key)
                    .map_err(Error::from),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => load_or_create_key(path),
                Err(e) => Err(e.into()),
            }
        }
        Err(e) => Err(e.into()),
    }
}

/// `hex(nonce).hex(ciphertext).hex(mac)`; the name is bound into the MAC so a sealed value
/// cannot be moved to another name. Fails closed if `/dev/urandom` cannot supply 32 bytes.
pub fn seal(key: &[u8; 32], name: &str, value: &str) -> String {
    try_seal(key, name, value).expect("seal: failed to read 32 bytes from /dev/urandom")
}

/// Fallible counterpart to [`seal`]: returns `Err` if `/dev/urandom` cannot supply 32 bytes.
pub fn try_seal(key: &[u8; 32], name: &str, value: &str) -> Result<String> {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut urandom = [0u8; 32];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut urandom)?;
    let nonce: [u8; 32] = *blake3::Hasher::new()
        .update(&urandom)
        .update(&t.to_le_bytes())
        .update(&std::process::id().to_le_bytes())
        .finalize()
        .as_bytes();
    let plain = value.as_bytes();
    let ct: Vec<u8> = plain
        .iter()
        .zip(keystream(key, &nonce, plain.len()))
        .map(|(a, b)| a ^ b)
        .collect();
    Ok(format!(
        "{}.{}.{}",
        hex(&nonce),
        hex(&ct),
        mac(key, name, &nonce, &ct).to_hex()
    ))
}

/// The value sealed under `name` with `key`.
pub fn unseal(key: &[u8; 32], name: &str, sealed: &str) -> Result<String> {
    let bad = || Error::Catalog(format!("secret {name:?} cannot be opened with this key"));
    let mut parts = sealed.split('.');
    let (Some(n), Some(c), Some(m), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad());
    };
    let nonce: [u8; 32] = unhex(n).ok_or_else(bad)?.try_into().map_err(|_| bad())?;
    let ct = unhex(c).ok_or_else(bad)?;
    let expected = blake3::Hash::from_hex(m).map_err(|_| bad())?;
    if mac(key, name, &nonce, &ct) != expected {
        return Err(bad());
    }
    let plain: Vec<u8> = ct
        .iter()
        .zip(keystream(key, &nonce, ct.len()))
        .map(|(a, b)| a ^ b)
        .collect();
    String::from_utf8(plain).map_err(|_| Error::Catalog(format!("secret {name:?} is not UTF-8")))
}

fn keystream(key: &[u8; 32], nonce: &[u8; 32], len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    blake3::Hasher::new_keyed(key)
        .update(b"fg-secret-stream")
        .update(nonce)
        .finalize_xof()
        .fill(&mut out);
    out
}

fn mac(key: &[u8; 32], name: &str, nonce: &[u8; 32], ct: &[u8]) -> blake3::Hash {
    let mac_key = blake3::derive_key("fieldgraph secret mac", key);
    blake3::Hasher::new_keyed(&mac_key)
        .update(&(name.len() as u64).to_le_bytes())
        .update(name.as_bytes())
        .update(nonce)
        .update(ct)
        .finalize()
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    s.len()
        .is_multiple_of(2)
        .then(|| {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
                .collect()
        })
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_round_trips_and_hides_the_value() {
        let key = [7u8; 32];
        let sealed = seal(&key, "TOKEN", "s3cr3t-value");
        assert!(!sealed.contains("s3cr3t"));
        assert!(!sealed.contains(&hex(b"s3cr3t")));
        assert_eq!(unseal(&key, "TOKEN", &sealed).unwrap(), "s3cr3t-value");
        assert_ne!(sealed, seal(&key, "TOKEN", "s3cr3t-value"), "fresh nonce");
    }

    #[test]
    fn a_wrong_key_or_name_fails() {
        let sealed = seal(&[1u8; 32], "A", "v");
        assert!(unseal(&[2u8; 32], "A", &sealed).is_err());
        assert!(unseal(&[1u8; 32], "B", &sealed).is_err());
        assert!(unseal(&[1u8; 32], "A", "not.sealed").is_err());
    }

    #[test]
    fn names_with_nul_bytes_do_not_collide_in_mac() {
        let key = [9u8; 32];
        let nonce = [0u8; 32];
        assert_ne!(
            mac(&key, "a\0", &nonce, b"x"),
            mac(&key, "a", &nonce, b"\0x")
        );
        let sealed = seal(&key, "a\0b", "secret");
        assert_eq!(unseal(&key, "a\0b", &sealed).unwrap(), "secret");
        assert!(unseal(&key, "a", &sealed).is_err());
    }
}
