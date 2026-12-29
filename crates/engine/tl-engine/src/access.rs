//! What a caller may do. Every public operation asks here first, and anything unclear is refused.
use tl_api::Permission;
use tl_core::{Error, Result, Set, invalid};
use tl_run::{Caller, GitRun, StoreId};
use tl_tables::HeadRef;

pub(crate) struct Access<'a> {
    caller: &'a Caller,
}

/// Check that the caller belongs to this store and holds `permission`.
pub(crate) fn enter<'a>(store: &StoreId, caller: &'a Caller, permission: Permission) -> Result<Access<'a>> {
    if caller.principal.is_empty() || caller.store != *store {
        return Err(Error::PermissionDenied("the caller does not belong to this store".into()));
    }
    if !caller.scope.granted(permission.name()) {
        return Err(Error::PermissionDenied(format!("this token does not allow {}", permission.name())));
    }
    Ok(Access { caller })
}

/// Refuse results of unknown code on a protected branch.
pub(crate) fn provenance(branch: &str, head: &HeadRef, git: &GitRun) -> Result<()> {
    let reason = if git.git_sha.is_empty() {
        "code without a Git commit"
    } else if git.dirty_worktree {
        "uncommitted changes"
    } else if git.deps_overridden {
        "dependency overrides"
    } else {
        return Ok(());
    };
    if head.protected {
        return Err(Error::PermissionDenied(format!("branch {branch} is protected and takes no {reason}")));
    }
    Ok(())
}

impl Access<'_> {
    pub fn branch(&self, branch: &str) -> Result<&Self> {
        if branch.is_empty() {
            return Err(invalid("a branch needs a name"));
        }
        self.caller.scope.branch(branch)?;
        Ok(self)
    }

    /// The caller may see every table and branch, as system tables do.
    pub fn reads_all(&self) -> Result<&Self> {
        if self.caller.scope.reads_all() {
            return Ok(self);
        }
        Err(Error::PermissionDenied("system tables need a token without table or branch limits".into()))
    }

    /// The caller may read and write everything in the store.
    pub fn everything(&self) -> Result<&Self> {
        let scope = &self.caller.scope;
        if scope.reads_all() && scope.runs.is_none() && scope.calls.is_none() {
            return Ok(self);
        }
        Err(Error::PermissionDenied("this operation needs a token without table or branch limits".into()))
    }

    pub fn starts(&self, paths: &[String]) -> Result<&Self> {
        self.caller.scope.starts(paths)?;
        Ok(self)
    }

    /// Targets that only have a key. Without a name nobody can tell whether a limited caller may touch them.
    pub fn unnamed(&self) -> Result<&Self> {
        let scope = &self.caller.scope;
        if scope.tables.is_none() && scope.runs.is_none() {
            return Ok(self);
        }
        Err(Error::PermissionDenied("this token can only select tables by their names".into()))
    }

    /// The caller may run code that no earlier run of the branch used.
    pub fn new_code(&self) -> Result<&Self> {
        if self.caller.scope.code {
            return Ok(self);
        }
        Err(Error::PermissionDenied("this token does not allow code that the branch never ran".into()))
    }

    pub fn call(&self, service: &str) -> Result<&Self> {
        self.caller.scope.call(service)?;
        Ok(self)
    }

    pub fn table(&self, name: &str) -> Result<&Self> {
        self.caller.scope.table(name)?;
        Ok(self)
    }

    /// The table that a caller names by its key only. Without a name, only an unlimited caller may touch it.
    pub fn target(&self, names: impl IntoIterator<Item = String>) -> Result<&Self> {
        let scope = &self.caller.scope;
        if scope.tables.is_none() || names.into_iter().any(|name| scope.sees(&name)) {
            return Ok(self);
        }
        Err(Error::PermissionDenied("this token does not allow this table".into()))
    }

    /// Secrets and code of a compilation that is about to run.
    pub fn secrets(&self, names: &Set<String>) -> Result<&Self> {
        names.iter().try_for_each(|name| self.caller.scope.secret(name))?;
        Ok(self)
    }
}
