//! The limits of a caller that only the owner can check while it works: the
//! tables a query turns out to read, or the target of a run it repeats.
use std::sync::Arc;
use tl_core::{Error, Result, Set};

/// None allows every item. There is no `Default`: a caller that is not
/// limited says so with `Scope::everything`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub tables: Option<Set<String>>,
    /// Actors and services it may call.
    pub calls: Option<Set<String>>,
    /// Presets and targets it may start, repeat and stop.
    pub runs: Option<Set<String>>,
    /// Secrets a run it starts may use.
    pub secrets: Option<Set<String>>,
    /// Branch names, or prefixes ending in `*`.
    pub branches: Option<Set<String>>,
    /// Whether it may use code the project does not have yet.
    pub code: bool,
    pub limits: crate::Limits,
    /// Branches whose project keeps uncommitted changes off them. The engine only knows the rules of the store.
    pub committed: Set<String>,
    /// The names of all its permissions, for a page that hides what it may
    /// not do. Each operation was checked against the token itself.
    pub granted: Option<Set<&'static str>>,
}

/// Whether every branch that `inner` matches is matched by `outer`.
pub fn covers(outer: &str, inner: &str) -> bool {
    match outer.strip_suffix('*') {
        Some(prefix) => inner.starts_with(prefix),
        None => outer == inner,
    }
}

fn denied(message: String) -> Error {
    Error::PermissionDenied(message)
}

impl Scope {
    pub fn everything() -> Arc<Self> {
        Arc::new(Self {
            tables: None,
            calls: None,
            runs: None,
            secrets: None,
            branches: None,
            code: true,
            limits: Default::default(),
            committed: Set::new(),
            granted: None,
        })
    }

    pub fn granted(&self, permission: &str) -> bool {
        self.granted.as_ref().is_none_or(|granted| granted.contains(permission))
    }

    /// Whether it reads every table at every version.
    pub fn reads_all(&self) -> bool {
        self.tables.is_none() && self.branches.is_none()
    }

    pub fn sees(&self, table: &str) -> bool {
        self.tables.as_ref().is_none_or(|tables| tables.contains(table))
    }

    pub fn table(&self, table: &str) -> Result<()> {
        if self.sees(table) {
            return Ok(());
        }
        Err(denied(format!("this token does not allow reading {table}")))
    }

    /// Whether to list this actor or service. A caller limited to some
    /// tables learns only of those it may call.
    pub fn offers(&self, service: &str) -> bool {
        self.tables.is_none() || self.calls.as_ref().is_none_or(|calls| calls.contains(service))
    }

    pub fn call(&self, service: &str) -> Result<()> {
        if self.calls.as_ref().is_none_or(|calls| calls.contains(service)) {
            return Ok(());
        }
        Err(denied(format!("this token does not allow calling {service}")))
    }

    pub fn starts(&self, targets: &[String]) -> Result<()> {
        let outside = |target: &&String| self.runs.as_ref().is_some_and(|runs| !runs.contains(*target));
        match targets.iter().find(outside) {
            Some(target) => Err(denied(format!("this token does not allow run for {target}"))),
            None => Ok(()),
        }
    }

    /// A commit ID never matches: it may name a commit of any branch.
    pub fn enters(&self, branch: &str) -> bool {
        let commit = branch.len() == 64 && branch.bytes().all(|b| b.is_ascii_hexdigit());
        self.branches.is_none()
            || !commit
                && !branch.contains(':')
                && self
                    .branches
                    .as_ref()
                    .is_none_or(|allowed| allowed.iter().any(|pattern| covers(pattern, branch)))
    }

    pub fn branch(&self, branch: &str) -> Result<()> {
        if self.enters(branch) {
            return Ok(());
        }
        Err(denied(format!("this token does not allow branch {branch}")))
    }

    pub fn secret(&self, name: &str) -> Result<()> {
        if self.secrets.as_ref().is_none_or(|names| names.contains(name)) {
            return Ok(());
        }
        Err(denied(format!("this token does not allow use-secret for {name}")))
    }
}
