//! Secrets for `fg.secret(NAME)` (design §3.2): set with `fg secret set`, kept sealed in the
//! coordinator's catalog, resolved only on the worker. Values never enter tables, keys,
//! history or logs written by Fieldgraph.
//!
//! Sealing: a random nonce, a BLAKE3 keyed XOF as the keystream, and a BLAKE3 keyed MAC over
//! nonce and ciphertext. The 32-byte key lives outside the store and catalog, in
//! `FG_SECRET_KEY_FILE` or `$XDG_CONFIG_HOME/fieldgraph/secret.key` (created mode 0600).

use std::io::Read;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use fg_core::{Error, Result};
use fg_store::catalog::Catalog;

pub struct SecretStore {
    catalog: Catalog,
    key: [u8; 32],
}

impl SecretStore {
    pub fn open(catalog: Catalog) -> Result<SecretStore> {
        Ok(SecretStore {
            catalog,
            key: load_or_create_key(&key_path())?,
        })
    }

    pub async fn set(&self, name: &str, value: &str) -> Result<()> {
        if name.is_empty() {
            return Err(Error::Definition("a secret needs a name".into()));
        }
        self.catalog
            .set_secret(name, &seal(&self.key, name, value.as_bytes()))
            .await
    }

    /// `fg secret rm`: calls that name it fail from then on as if it was never set.
    pub async fn remove(&self, name: &str) -> Result<()> {
        if !self.catalog.remove_secret(name).await? {
            return Err(Error::NotFound(format!("secret {name:?}")));
        }
        Ok(())
    }

    /// The value of a secret, None if it was never set.
    pub async fn get(&self, name: &str) -> Result<Option<String>> {
        let Some(sealed) = self.catalog.secret(name).await? else {
            return Ok(None);
        };
        let plain = unseal(&self.key, name, &sealed)?;
        String::from_utf8(plain)
            .map(Some)
            .map_err(|_| Error::Catalog(format!("secret {name:?} is not UTF-8")))
    }
}

pub(crate) fn key_path() -> PathBuf {
    if let Some(p) = std::env::var_os("FG_SECRET_KEY_FILE") {
        return PathBuf::from(p);
    }
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
        .unwrap_or_else(|| PathBuf::from("."));
    config.join("fieldgraph").join("secret.key")
}

fn load_or_create_key(path: &std::path::Path) -> Result<[u8; 32]> {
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
                Ok(mut f) => {
                    std::io::Write::write_all(&mut f, &key)?;
                    Ok(key)
                }
                // Another process created it first: use theirs.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => load_or_create_key(path),
                Err(e) => Err(e.into()),
            }
        }
        Err(e) => Err(e.into()),
    }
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
        .update(name.as_bytes())
        .update(&[0])
        .update(nonce)
        .update(ct)
        .finalize()
}

/// `hex(nonce) . hex(ciphertext) . hex(mac)`; the name is bound into the MAC so a sealed
/// value cannot be moved to another name.
fn seal(key: &[u8; 32], name: &str, plain: &[u8]) -> String {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let mut urandom = [0u8; 32];
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        let _ = f.read_exact(&mut urandom);
    }
    let nonce: [u8; 32] = *blake3::Hasher::new()
        .update(&urandom)
        .update(&t.to_le_bytes())
        .update(&std::process::id().to_le_bytes())
        .finalize()
        .as_bytes();
    let ct: Vec<u8> = plain
        .iter()
        .zip(keystream(key, &nonce, plain.len()))
        .map(|(a, b)| a ^ b)
        .collect();
    format!(
        "{}.{}.{}",
        hex(&nonce),
        hex(&ct),
        mac(key, name, &nonce, &ct).to_hex()
    )
}

fn unseal(key: &[u8; 32], name: &str, sealed: &str) -> Result<Vec<u8>> {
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
    Ok(ct
        .iter()
        .zip(keystream(key, &nonce, ct.len()))
        .map(|(a, b)| a ^ b)
        .collect())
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
        let sealed = seal(&key, "TOKEN", b"s3cr3t-value");
        assert!(!sealed.contains("s3cr3t"));
        assert!(!sealed.contains(&hex(b"s3cr3t")));
        assert_eq!(unseal(&key, "TOKEN", &sealed).unwrap(), b"s3cr3t-value");
        assert_ne!(sealed, seal(&key, "TOKEN", b"s3cr3t-value"), "fresh nonce");
    }

    #[test]
    fn a_wrong_key_or_name_fails() {
        let sealed = seal(&[1u8; 32], "A", b"v");
        assert!(unseal(&[2u8; 32], "A", &sealed).is_err());
        assert!(unseal(&[1u8; 32], "B", &sealed).is_err());
    }

    #[test]
    fn the_key_is_created_once_with_private_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k/secret.key");
        let a = load_or_create_key(&path).unwrap();
        assert_eq!(a, load_or_create_key(&path).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }
}
