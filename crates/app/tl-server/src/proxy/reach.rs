//! Which objects a token reaches.
use tl_api::Permission;
use tl_core::{Error, Result};
use tl_engine::{ProjectStore, is_upstream};

use crate::auth::Ask;
use crate::http::may_join;
use crate::listen::Way;
use crate::registry::{Credential, ObjectScope};
use crate::server::Server;

const MAX_KEY: usize = 1024;

/// A key that means the same to every store and file system. One with `..` could leave its prefix.
pub(crate) fn check_key(key: &str) -> Result<()> {
    let part = |part: &str| {
        !part.is_empty()
            && !part.starts_with('.')
            && !part.contains(['\\', '%'])
            && !part.contains(char::is_control)
    };
    if key.len() > MAX_KEY || !key.trim_end_matches('/').split('/').all(part) || key.ends_with("//") {
        return Err(Error::PermissionDenied("this is not the key of an object".into()));
    }
    Ok(())
}

fn covers(scope: &ObjectScope, key: &str) -> bool {
    let prefix = scope.prefix.trim_end_matches('/');
    key.strip_prefix(prefix).is_some_and(|rest| rest.starts_with('/') && rest.len() > 1)
}

/// What a request may do with objects.
#[derive(Clone, PartialEq, Eq)]
pub(super) enum Reach {
    /// A node of the cluster, which opens the store itself.
    Worker,
    /// A worker, below its prefix.
    Scope(ObjectScope),
    /// A user of all data, who reads the versions of the store and nothing else of it.
    Upstream,
}

/// What holds for the writes of an object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rule {
    Any,
    /// The first write is the last one.
    Once,
    /// A small object, whose writer has to know what it replaces.
    Ref,
}

impl Reach {
    pub fn of(server: &Server, credential: &Credential, way: Way) -> Result<Self> {
        match &credential.objects {
            Some(scope) => Ok(Self::Scope(scope.clone())),
            // Whoever may join sees and changes all of this as a peer as well.
            None if may_join(server, &credential.access, way).is_ok() => Ok(Self::Worker),
            None => Ask::Whole(&[Permission::Read, Permission::Storage])
                .check(&credential.access)
                .map(|()| Self::Upstream),
        }
    }

    pub fn reads(&self, key: &str) -> bool {
        match self {
            Self::Worker => ProjectStore::peers_read(key),
            Self::Scope(scope) => covers(scope, key),
            Self::Upstream => is_upstream(key),
        }
    }

    /// How it may write this object, if at all.
    pub fn writes(&self, key: &str) -> Option<Rule> {
        match self {
            Self::Worker if ProjectStore::peers_create(key) => Some(Rule::Once),
            Self::Worker if ProjectStore::peers_swap(key) => Some(Rule::Ref),
            Self::Scope(scope) if scope.write && covers(scope, key) => Some(Rule::Any),
            Self::Worker | Self::Scope(_) | Self::Upstream => None,
        }
    }

    pub fn deletes(&self, key: &str) -> bool {
        match self {
            Self::Worker => ProjectStore::peers_delete(key),
            Self::Scope(scope) => scope.write && covers(scope, key),
            Self::Upstream => false,
        }
    }

    /// Whether it may list what begins with `prefix`, of which it then sees what it reads.
    pub fn lists(&self, prefix: &str) -> bool {
        match self {
            Self::Worker => ProjectStore::lists_for_peers(prefix),
            Self::Scope(scope) => {
                let rest = prefix.strip_prefix(scope.prefix.trim_end_matches('/'));
                rest.is_some_and(|rest| rest.starts_with('/'))
            }
            Self::Upstream => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_covers_whole_segments() {
        let scope = ObjectScope { prefix: "tenants/a".into(), write: false };
        assert!(covers(&scope, "tenants/a/x"));
        for outside in ["tenants/a", "tenants/a/", "tenants/ab", "tenants/ab/x", "tenants", "x/tenants/a/x"] {
            assert!(!covers(&scope, outside), "{outside}");
        }
        assert!(covers(&ObjectScope { prefix: "tenants/a/".into(), write: false }, "tenants/a/x"));
    }

    #[test]
    fn keys_have_one_meaning() {
        for good in ["a", "a/b.c", "a/b/"] {
            assert!(check_key(good).is_ok(), "{good}");
        }
        for bad in
            ["", "/", "/a", "a//b", "a//", "a/../b", "..", "a/./b", "a/.b", "a\\b", "a\0", "a/%2e%2e/b"]
        {
            assert!(check_key(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_list_stays_below_the_prefix() {
        let scope = Reach::Scope(ObjectScope { prefix: "tenants/a".into(), write: false });
        assert!(scope.lists("tenants/a/") && scope.lists("tenants/a/x"));
        assert!(!scope.lists("") && !scope.lists("tenants/a") && !scope.lists("tenants/ab/"));
        assert!(Reach::Worker.lists("") && !Reach::Upstream.lists(""));
    }
}
