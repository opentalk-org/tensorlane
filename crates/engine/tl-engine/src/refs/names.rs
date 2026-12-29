//! Which names may become the key of a ref. A name is checked before anybody builds a key from it, so that none
//! of them reaches the refs of something else.
use tl_core::{Result, invalid};

use crate::plan::{REMOTE, is_commit_id};

const MAX_NAME: usize = 256;

fn part(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && !name.contains("..")
        && !name.contains(['/', '\\', ':'])
        && !name.contains(char::is_control)
}

fn checked(what: &str, name: &str, valid: bool) -> Result<()> {
    if valid && name.len() <= MAX_NAME {
        return Ok(());
    }
    let shown: String = name.chars().take(64).collect();
    Err(invalid(format!("{shown:?} cannot name a {what}")))
}

/// The ID of a run, a pin or a share.
pub(crate) fn id(what: &str, name: &str) -> Result<()> {
    checked(what, name, part(name))
}

/// A commit ID always means that commit, so a tag with such a name would never be found.
pub(crate) fn tag(name: &str) -> Result<()> {
    checked("tag", name, part(name) && !is_commit_id(name))
}

/// A version that is named for good.
pub(crate) fn commit(name: &str) -> Result<()> {
    checked("commit", name, is_commit_id(name))
}

/// A branch that is written. Its name may have several parts.
pub(crate) fn branch(name: &str) -> Result<()> {
    checked("branch", name, name.split('/').all(part) && !is_commit_id(name))
}

/// Anything that names a version to read.
pub(crate) fn reference(name: &str) -> Result<()> {
    checked("version", name, name.strip_prefix(REMOTE).unwrap_or(name).split('/').all(part))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_name_leaves_its_place() {
        let long = "x".repeat(MAX_NAME + 1);
        let bad =
            ["", "../heads/main", "a/../b", "..", ".a", "a\\b", "a\0b", "a:b", "a//b", "/a", "a/", &long];
        for bad in bad {
            let checks = [tag(bad), branch(bad), reference(bad), id("pin", bad)];
            assert!(checks.iter().all(Result::is_err), "{bad:?}");
        }
        let commit = "0123456789abcdef".repeat(4);
        assert!(tag(&commit).is_err() && branch(&commit).is_err() && reference(&commit).is_ok());
        assert!(tag("a/b").is_err() && id("pin", "a/b").is_err() && branch("try/x-1.2").is_ok());
        assert!(tag("v1.0").is_ok() && reference("remote:origin/main").is_ok());
    }
}
