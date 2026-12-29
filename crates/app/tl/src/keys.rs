//! The key that seals secrets and tokens. It stays outside the store and outside the checkout.
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use tl_core::{Result, invalid, runtime};
use tl_engine::ProjectStore;
use tl_run::StoreId;
use tl_server::{Kek, Registry, Vault, Wiped};

use crate::paths::{config, private_file, read_private};

fn keyring(profile: &str) -> Result<Kek> {
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
    if profile.is_empty() || profile.len() > 128 || !profile.bytes().all(plain) {
        return Err(invalid("TL_KEK_KEYRING is an invalid Secret Service profile"));
    }
    let mut lookup = Command::new("secret-tool");
    lookup.args(["lookup", "service", "tensorlane", "profile", profile]);
    let output =
        lookup.output().map_err(|error| runtime(format!("TL_KEK_KEYRING needs secret-tool: {error}")))?;
    let found = Wiped::from(output.stdout);
    let text = std::str::from_utf8(&found).ok().filter(|_| output.status.success());
    // It ends its answer with a new line on a terminal only, but some versions always do.
    let key = text.and_then(|text| Kek::from_hex(text.strip_suffix('\n').unwrap_or(text)).ok());
    key.ok_or_else(|| invalid(format!("the keyring has no key of 64 hex digits for the profile {profile}")))
}

fn whole(bytes: &[u8], path: &Path) -> Result<Kek> {
    let wrong = |_| invalid(format!("a key file must hold exactly 32 random bytes: {}", path.display()));
    <&[u8; 32]>::try_from(bytes).map(Kek::new).map_err(wrong)
}

fn file(path: &Path) -> Result<Kek> {
    let found = read_private(path)?;
    whole(&found.ok_or_else(|| invalid(format!("there is no key at {}", path.display())))?, path)
}

/// The key of this account for a store, made at the first use.
fn own(dir: &Path, store: &StoreId) -> Result<Kek> {
    // It becomes the name of a file.
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-_".contains(&byte);
    if store.0.is_empty() || !store.0.bytes().all(plain) {
        return Err(invalid(format!("{:?} is no ID of a store", store.0)));
    }
    let path = dir.join(format!("{}.kek", store.0));
    whole(&private_file(&path, || Ok(Kek::fresh()?.to_vec().into()))?, &path)
}

/// The key that the environment names, or the one of this account for the store.
pub fn kek(store: &StoreId) -> Result<Kek> {
    let text = |name: &str| {
        let value = std::env::var_os(name).map(|value| value.into_string());
        value.transpose().map_err(|_| invalid(format!("{name} is not UTF-8")))
    };
    match (std::env::var_os("TL_KEK_FILE"), text("TL_KEK_KEYRING")?, text("TL_KEK")?) {
        (None, None, None) => own(&config()?.join("keys"), store),
        (Some(path), None, None) => file(Path::new(&path)),
        (None, Some(profile), None) => keyring(&profile),
        (None, None, Some(hex)) => {
            let key = Kek::from_hex(&hex).map_err(|error| invalid(format!("TL_KEK: {error}")));
            drop(Wiped::from(hex.into_bytes()));
            key
        }
        _ => Err(invalid(
            "several sources of the key are set, select one of TL_KEK_FILE, TL_KEK_KEYRING and TL_KEK",
        )),
    }
}

/// The secrets of a store, sealed in its refs.
pub fn vault(store: &ProjectStore) -> Result<Vault> {
    Ok(Vault::new(Arc::new(store.clone()), kek(&store.id)?, &store.id))
}

/// Tokens in a store. `operator` is the token of whoever runs the server.
pub fn registry(store: &ProjectStore, operator: Option<&str>) -> Result<Registry> {
    Registry::new(Arc::new(store.clone()), &kek(&store.id)?, operator)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_store_keeps_its_key_and_cannot_choose_its_place() {
        let dir = tempfile::tempdir().unwrap();
        let keys = dir.path().join("keys");
        let store = StoreId("0198-a".into());
        let sealed = own(&keys, &store).unwrap().seal("a", "b", b"c").unwrap();
        assert_eq!(**own(&keys, &store).unwrap().open("a", "b", &sealed).unwrap(), *b"c");
        for bad in ["", ".", "..", "../other", "a/b", "a b", "a\0"] {
            assert!(own(&keys, &StoreId(bad.into())).is_err(), "{bad:?}");
        }
        assert_eq!(std::fs::read_dir(&keys).unwrap().count(), 1);
        std::fs::remove_file(keys.join("0198-a.kek")).unwrap();
        crate::paths::write_private(&keys.join("0198-a.kek"), &[1; 31]).unwrap();
        assert!(own(&keys, &store).is_err(), "a key that is cut off");
    }
}
