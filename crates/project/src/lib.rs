//! Loads a TensorLane project and every dependency it reaches, and resolves import paths to files.
//!
//! Loading is eager: the root package, its manifests and every Git dependency (fetched when the
//! local cache lacks it) are read up front, so checking sees the whole program at once.

mod error;
mod files;
mod git;
mod load;
mod package;
mod python;
mod resolve;
mod source;
#[cfg(test)]
mod tests;

pub use error::{LoadError, LoadErrorKind, LoadErrors, Location, ResolveError};
pub use files::{FileId, FileKind, LineIndex, SourceFile};
pub use git::{GitCache, GitError};
pub use package::{ManifestFiles, Origin, Package, PackageId};
pub use python::PythonLock;
pub use source::{DirSource, Loader, Machine, MemorySource, Source};

use files::Files;

/// A root package and every package it depends on, directly or not.
#[derive(Debug)]
pub struct Project {
    /// Indexed by `PackageId`; the root is first.
    packages: Vec<Package>,
    files: Files,
}

impl Project {
    /// Loads the package in `root` and, through `loader`, all of its dependencies.
    pub fn load(root: Box<dyn Source>, loader: &dyn Loader) -> Result<Self, LoadErrors> {
        load::load(root, loader)
    }

    pub fn root(&self) -> &Package {
        &self.packages[PackageId::ROOT.index()]
    }

    pub fn package(&self, id: PackageId) -> &Package {
        &self.packages[id.index()]
    }

    pub fn packages(&self) -> impl Iterator<Item = &Package> {
        self.packages.iter()
    }

    pub fn file(&self, id: FileId) -> &SourceFile {
        self.files.get(id)
    }

    /// The `.tlane` files of `package`, in path order.
    pub fn modules(&self, package: PackageId) -> impl Iterator<Item = FileId> + '_ {
        self.package(package).files.iter().copied().filter(|&f| self.file(f).kind == FileKind::Module)
    }

    /// The modules an `import "…"` in `from` names; a glob can name several, in path order.
    pub fn resolve_module(&self, from: FileId, path: &str) -> Result<Vec<FileId>, ResolveError> {
        resolve::module(self, from, path)
    }

    /// The Python file a `from "….py" import …` in `from` names.
    pub fn resolve_leaf(&self, from: FileId, path: &str) -> Result<FileId, ResolveError> {
        resolve::leaf(self, from, path)
    }

    /// The source or stub of a `from pkg "…" import …` in `from`, after checking the package is
    /// pinned in that package's Python lockfile.
    pub fn resolve_package(&self, from: FileId, module: &str) -> Result<FileId, ResolveError> {
        resolve::package(self, from, module)
    }
}
