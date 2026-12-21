use crate::files::FileId;
use crate::python::PythonLock;
use manifest::{DepName, GitSha, GitUrl, Local, LocalPath, Lock, Manifest};
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PackageId(u32);

impl PackageId {
    pub const ROOT: Self = Self(0);

    pub(crate) fn new(index: usize) -> Self {
        Self(u32::try_from(index).unwrap_or(u32::MAX))
    }

    pub(crate) fn index(self) -> usize {
        self.0 as usize
    }
}

/// Where a package's files came from; packages with the same origin are loaded once.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Origin {
    Root,
    /// A root dependency replaced by a local checkout in `tl.local.toml`.
    Override(LocalPath),
    Git {
        url: GitUrl,
        sha: GitSha,
    },
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Origin::Root => f.write_str("."),
            Origin::Override(path) => write!(f, "{path}"),
            Origin::Git { url, sha } => write!(f, "{url}@{}", &sha.as_str()[..12]),
        }
    }
}

#[derive(Debug)]
pub struct Package {
    pub id: PackageId,
    pub origin: Origin,
    pub manifest: Manifest,
    pub lock: Lock,
    /// Machine settings; only the root package's apply.
    pub local: Option<Local>,
    pub python: PythonLock,
    /// Each `@name` this package can import, and the package it names.
    pub deps: BTreeMap<DepName, PackageId>,
    /// Manifests, modules and Python files, in path order.
    pub files: Vec<FileId>,
    /// The manifests that were present, for pointing errors into them.
    pub manifest_files: ManifestFiles,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ManifestFiles {
    pub manifest: Option<FileId>,
    pub lock: Option<FileId>,
    pub local: Option<FileId>,
    pub python: Option<FileId>,
}
