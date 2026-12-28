//! Object key rules shared by every store, so a bucket and a directory hold the same keys.
use tl_core::{Result, invalid};

/// Top-level directory of unfinished local writes. Never a key.
pub(crate) const STAGING: &str = ".staging";

/// Accept `a/b/c` keys that name one file below the store root on disk and survive an XML listing.
pub fn check_key(key: &str) -> Result<()> {
    if !key.split('/').all(is_name) || key.split('/').next() == Some(STAGING) {
        return Err(invalid(format!("invalid object key {key:?}")));
    }
    Ok(())
}

/// Accept the empty prefix, a directory `a/b/` or a partial name `a/b/pre`.
pub fn check_prefix(prefix: &str) -> Result<()> {
    if prefix.is_empty() { Ok(()) } else { check_key(prefix.strip_suffix('/').unwrap_or(prefix)) }
}

pub(crate) fn is_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains(|c: char| c == '\\' || c.is_control())
}

#[test]
fn keys_stay_inside_the_store() {
    for key in ["a", "refs/heads/exp/v2", "packs/s/0a.pk", "a..b/.c", "x/.staging/y", "ż/日 本+&"] {
        assert!(check_key(key).is_ok(), "{key}");
    }
    for key in [
        "",
        "/a",
        "a/",
        "a//b",
        ".",
        "..",
        "a/../b",
        "a/..",
        "a\\b",
        "a\0b",
        "a\nb",
        ".staging",
        ".staging/x",
    ] {
        assert!(check_key(key).is_err(), "{key:?}");
    }
    for prefix in ["", "refs/", "refs/he"] {
        assert!(check_prefix(prefix).is_ok(), "{prefix}");
    }
    for prefix in ["/", "../", "a//", ".staging/"] {
        assert!(check_prefix(prefix).is_err(), "{prefix}");
    }
}
