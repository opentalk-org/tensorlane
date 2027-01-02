//! What a caller may do. Every public operation asks here first, and anything unclear is refused.
use tl_api::Permission;
use tl_core::{Error, Result, Set};
use tl_run::{Caller, GitRun, StoreId, covers};
use tl_tables::HeadRef;

use crate::LocalEngine;
use crate::refs::names;

/// A caller that holds `permission`. What it is limited to depends on that: a token for edits needs no right to
/// read, and what it may not do otherwise says nothing about them.
pub(crate) struct Access<'a> {
    pub caller: &'a Caller,
    permission: Permission,
}

/// Check that the caller belongs to this store and holds `permission`.
pub(crate) fn enter<'a>(store: &StoreId, caller: &'a Caller, permission: Permission) -> Result<Access<'a>> {
    if caller.principal.is_empty() || caller.store != *store {
        return Err(Error::PermissionDenied("the caller does not belong to this store".into()));
    }
    if !caller.scope.granted(permission.name()) {
        return Err(Error::PermissionDenied(format!("this token does not allow {}", permission.name())));
    }
    Ok(Access { caller, permission })
}

/// A caller that asks about runs, which it may do with the right to read or to run.
pub(crate) fn follow<'a>(store: &StoreId, caller: &'a Caller) -> Result<Access<'a>> {
    let reads = caller.scope.granted(Permission::Read.name());
    enter(store, caller, if reads { Permission::Read } else { Permission::Run })
}

/// Branches of a server that take only what somebody committed, whoever sends it.
const COMMITTED: [&str; 2] = ["main", "v*"];

/// What a branch demands of the code behind its commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Demand {
    Nothing,
    /// No uncommitted changes. Commits without any code, such as those of rows, are fine.
    Committed,
    /// A Git commit that has all of it.
    Known,
}

impl LocalEngine {
    /// What a branch with this head demands, also by what the project of the caller says about it.
    pub(crate) fn demand(&self, caller: Option<&Caller>, branch: &str, head: &HeadRef) -> Demand {
        let fixed = || self.services().hosted && COMMITTED.iter().any(|name| covers(name, branch));
        match head.protected {
            true => Demand::Known,
            false if caller.is_some_and(|by| by.scope.committed.contains(branch)) || fixed() => {
                Demand::Committed
            }
            false => Demand::Nothing,
        }
    }
}

/// Refuse results of code that the branch does not take.
pub(crate) fn provenance(branch: &str, demand: Demand, git: &GitRun) -> Result<()> {
    let reason = if git.deps_overridden {
        "dependency overrides"
    } else if git.dirty_worktree {
        "uncommitted changes"
    } else if git.git_sha.is_empty() && demand == Demand::Known {
        "code without a Git commit"
    } else {
        return Ok(());
    };
    if demand == Demand::Nothing {
        return Ok(());
    }
    Err(Error::PermissionDenied(format!("branch {branch} is protected and takes no {reason}")))
}

fn denied<T>(message: &str) -> Result<T> {
    Err(Error::PermissionDenied(message.into()))
}

/// Whether `items` allow the table `name`, which they can also do with its whole file.
fn allows(items: &Set<String>, name: &str) -> bool {
    items.contains(name) || name.split_once(':').is_some_and(|(file, _)| items.contains(file))
}

impl Access<'_> {
    /// A version that the caller may read or change.
    pub fn branch(&self, branch: &str) -> Result<&Self> {
        names::reference(branch)?;
        self.caller.scope.branch(branch)?;
        Ok(self)
    }

    /// A branch that the caller is about to write.
    pub fn writes(&self, branch: &str) -> Result<&Self> {
        names::branch(branch)?;
        self.branch(branch)
    }

    pub fn enters(&self, branch: &str) -> bool {
        self.caller.scope.enters(branch)
    }

    /// The caller may name branches only. A tag or a commit could be a version of one that it may not see.
    pub fn heads_only(&self) -> bool {
        self.caller.scope.branches.is_some()
    }

    /// Tables that the caller may learn about, or `None` for all. This holds for every token: one that may not read
    /// any rows learns nothing about hidden tables from its other operations either.
    fn readable(&self) -> Option<&Set<String>> {
        self.caller.scope.tables.as_ref()
    }

    /// Tables that a token without a list of its own for this permission is limited to. No tables at all says that
    /// reading is not allowed, which is no limit for anything else.
    fn named(&self) -> Option<&Set<String>> {
        let scope = &self.caller.scope;
        let reads = scope.granted(Permission::Read.name());
        scope.tables.as_ref().filter(|tables| !tables.is_empty() || reads)
    }

    /// Tables that the caller may touch with this permission, or `None` for all.
    pub fn limit(&self) -> Option<&Set<String>> {
        let scope = &self.caller.scope;
        match self.permission {
            Permission::Run => scope.runs.as_ref().or_else(|| self.named()),
            // Whoever checked the edit names its table here.
            Permission::Edit => self.named(),
            _ => self.readable(),
        }
    }

    pub fn sees(&self, table: &str) -> bool {
        self.readable().is_none_or(|tables| tables.contains(table))
    }

    /// Whether every table is visible.
    pub fn sees_all(&self) -> bool {
        self.readable().is_none()
    }

    /// Whether the caller may learn about a run, by the names of its targets: it has to see each of them, or be
    /// allowed to start it.
    pub fn follows(&self, targets: &str) -> bool {
        let scope = &self.caller.scope;
        let read = scope.granted(Permission::Read.name()).then_some(scope.tables.as_ref());
        let run = scope.granted(Permission::Run.name());
        let run = run.then(|| scope.runs.as_ref().or_else(|| self.named()));
        let within = |limit: Option<Option<&Set<String>>>, name: &str| {
            limit.is_some_and(|limit| limit.is_none_or(|items| allows(items, name)))
        };
        read == Some(None)
            || run == Some(None)
            || !targets.is_empty() && targets.split(", ").all(|name| within(read, name) || within(run, name))
    }

    /// The caller may stop a run with these targets.
    pub fn stops(&self, targets: &str) -> Result<&Self> {
        let named = |items| !targets.is_empty() && targets.split(", ").all(|name| allows(items, name));
        if self.limit().is_none_or(named) {
            return Ok(self);
        }
        denied("this token does not allow stopping this run")
    }

    /// The caller may see every table and branch, as system tables do.
    pub fn reads_all(&self) -> Result<&Self> {
        if self.sees_all() && !self.heads_only() {
            return Ok(self);
        }
        denied("this needs a token without table or branch limits")
    }

    /// The operation belongs to no branch.
    pub fn whole(&self) -> Result<&Self> {
        if self.heads_only() {
            return denied("this operation needs a token without branch limits");
        }
        Ok(self)
    }

    /// The caller may read and write everything in the store.
    pub fn everything(&self) -> Result<&Self> {
        let scope = &self.caller.scope;
        if scope.reads_all() && scope.runs.is_none() && scope.calls.is_none() {
            return Ok(self);
        }
        denied("this operation needs a token without table or branch limits")
    }

    /// Everything that a run or a plan was asked for.
    pub fn selects(&self, paths: &[String]) -> Result<&Self> {
        if let Some(items) = self.limit()
            && let Some(path) = paths.iter().find(|path| !items.contains(*path))
        {
            let what = self.permission.name();
            return denied(&format!("this token does not allow {what} for {path}"));
        }
        Ok(self)
    }

    /// Targets that only have a key. Without a name nobody can tell whether a limited caller may touch them.
    pub fn unnamed(&self) -> Result<&Self> {
        if self.limit().is_none() {
            return Ok(self);
        }
        denied("this token can only select tables by their names")
    }

    /// The caller may run code that no earlier run of the branch used.
    pub fn new_code(&self) -> Result<&Self> {
        if self.caller.scope.code {
            return Ok(self);
        }
        denied("this token does not allow code that the branch never ran")
    }

    pub fn call(&self, service: &str) -> Result<&Self> {
        self.caller.scope.call(service)?;
        Ok(self)
    }

    pub fn table(&self, name: &str) -> Result<&Self> {
        if self.sees(name) {
            return Ok(self);
        }
        denied(&format!("this token does not allow reading {name}"))
    }

    /// The table that a caller names by its key only. Without a name, only an unlimited caller may touch it.
    pub fn target(&self, names: impl IntoIterator<Item = String>) -> Result<&Self> {
        if self.limit().is_none_or(|items| names.into_iter().any(|name| items.contains(&name))) {
            return Ok(self);
        }
        denied("this token does not allow this table")
    }

    /// The older version of a table that a source reads, by the names of that table there. A plan shows its commit and
    /// its columns. A run shows nobody what it reads, just like the current tables that it reads.
    pub fn reads_version(&self, names: impl IntoIterator<Item = String>) -> Result<&Self> {
        match self.permission {
            Permission::Run => Ok(self),
            _ => self.target(names),
        }
    }

    /// The caller may change what is stored of this table, whether it may read it or not.
    pub fn stores(&self, name: &str) -> Result<&Self> {
        if self.caller.scope.tables.as_ref().is_none_or(|tables| tables.contains(name)) {
            return Ok(self);
        }
        denied("this token does not allow this table")
    }

    /// The caller may start or end the protection of a table, or of a whole version without a name. That one has the rows of every
    /// table, so a caller with a list of tables may not. A token for branches alone has no such list.
    pub fn releases(&self, table: Option<&str>) -> Result<&Self> {
        if self.named().is_none_or(|tables| table.is_some_and(|table| tables.contains(table))) {
            return Ok(self);
        }
        denied("this token does not allow this pin")
    }

    /// Secrets and code of a compilation that is about to run.
    pub fn secrets<'n>(&self, names: impl IntoIterator<Item = &'n String>) -> Result<&Self> {
        names.into_iter().try_for_each(|name| self.caller.scope.secret(name))?;
        Ok(self)
    }
}
