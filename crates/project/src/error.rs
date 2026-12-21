use crate::files::{FileId, Files, SourceFile};
use crate::git::GitError;
use crate::package::Origin;
use manifest::{DepName, GitSha, GitUrl, LocalPath, RepoPath};
use std::fmt;
use std::ops::Range;

/// A byte range in a loaded file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Location {
    pub file: FileId,
    pub span: Range<usize>,
}

#[derive(Debug)]
pub struct LoadError {
    pub kind: LoadErrorKind,
    /// Where in a manifest the problem is, when it is in one.
    pub location: Option<Location>,
}

#[derive(Debug)]
pub enum LoadErrorKind {
    Read {
        origin: Origin,
        path: Option<RepoPath>,
        error: std::io::Error,
    },
    Manifest(manifest::Error),
    /// A `[deps.override]` names a dependency that `tl.toml` does not declare.
    UnknownOverride {
        name: DepName,
    },
    /// A dependency has no pin in `tl.lock`.
    MissingPin {
        name: DepName,
    },
    /// A dependency's pin records a different URL or revision than `tl.toml`.
    StalePin {
        name: DepName,
    },
    /// `tl.lock` pins a dependency that `tl.toml` no longer declares.
    UnusedPin {
        name: DepName,
    },
    /// An override's checkout could not be opened.
    Override {
        name: DepName,
        path: LocalPath,
        error: std::io::Error,
    },
    Fetch {
        name: DepName,
        url: GitUrl,
        sha: GitSha,
        error: GitError,
    },
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const UPDATE: &str = "run `tl check --update-lock`";
        match &self.kind {
            LoadErrorKind::Read { origin, path: Some(path), error } => {
                write!(f, "cannot read {path} in {origin}: {error}")
            }
            LoadErrorKind::Read { origin, path: None, error } => {
                write!(f, "cannot list the files of {origin}: {error}")
            }
            LoadErrorKind::Manifest(e) => f.write_str(&e.message),
            LoadErrorKind::UnknownOverride { name } => {
                write!(f, "`[deps.override]` names `{name}`, which `tl.toml` does not declare")
            }
            LoadErrorKind::MissingPin { name } => {
                write!(f, "dependency `{name}` is not pinned in `tl.lock`; {UPDATE}")
            }
            LoadErrorKind::StalePin { name } => {
                write!(f, "the pin for `{name}` in `tl.lock` does not match `tl.toml`; {UPDATE}")
            }
            LoadErrorKind::UnusedPin { name } => {
                write!(f, "`tl.lock` pins `{name}`, which `tl.toml` does not declare; {UPDATE}")
            }
            LoadErrorKind::Override { name, path, error } => {
                write!(f, "cannot open `{path}`, the override for `{name}`: {error}")
            }
            LoadErrorKind::Fetch { name, error, .. } => {
                write!(f, "cannot fetch dependency `{name}`: {error}")
            }
        }
    }
}

impl std::error::Error for LoadError {}

/// Every error from a failed load, with the files it read so locations can be shown.
#[derive(Debug)]
pub struct LoadErrors {
    pub errors: Vec<LoadError>,
    pub(crate) files: Files,
    /// Indexed by `PackageId`.
    pub(crate) origins: Vec<Origin>,
}

impl LoadErrors {
    pub fn file(&self, id: FileId) -> &SourceFile {
        self.files.get(id)
    }
}

impl fmt::Display for LoadErrors {
    /// One `file:line:column: message` line per error; files outside the root package are
    /// prefixed with their package's origin.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for error in &self.errors {
            if let Some(location) = &error.location {
                let file = self.file(location.file);
                let (line, column) = file.lines.position(&file.text, location.span.start);
                match &self.origins[file.package.index()] {
                    Origin::Root => write!(f, "{}:{line}:{column}: ", file.path)?,
                    origin => write!(f, "{origin}/{}:{line}:{column}: ", file.path)?,
                }
            }
            writeln!(f, "{error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for LoadErrors {}

/// Why an import path names no file; the caller adds the import's location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolveError {
    /// An absolute path, a path with `.` or `..` segments, or an empty one.
    InvalidPath {
        path: String,
    },
    /// `import` takes `.tlane` paths and `from "…"` takes `.py` paths.
    WrongExtension {
        path: String,
        expected: &'static str,
    },
    /// An `@name/…` path with a name the importing package does not declare.
    UnknownDependency {
        name: String,
    },
    NoSuchFile {
        path: String,
    },
    /// A glob matched no module.
    NoMatches {
        pattern: String,
    },
    /// `from pkg` names a package missing from the importing package's Python lockfile.
    UnpinnedPackage {
        module: String,
    },
    /// A pinned package has neither a `.pyi` nor a `.py` file for the module.
    NoPackageSource {
        module: String,
    },
}

impl fmt::Display for ResolveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResolveError::InvalidPath { path } => {
                write!(f, "`{path}` is not a relative path inside the package (no `.`, `..` or empty parts)")
            }
            ResolveError::WrongExtension { path, expected } => {
                write!(f, "`{path}` is not a `{expected}` file")
            }
            ResolveError::UnknownDependency { name } => {
                write!(f, "`@{name}` is not a dependency declared in this package's `tl.toml`")
            }
            ResolveError::NoSuchFile { path } => write!(f, "no file `{path}`"),
            ResolveError::NoMatches { pattern } => write!(f, "no module matches `{pattern}`"),
            ResolveError::UnpinnedPackage { module } => {
                write!(f, "package `{module}` is not pinned in this package's Python lockfile")
            }
            ResolveError::NoPackageSource { module } => {
                write!(f, "no `.pyi` or `.py` file for `{module}` in this package")
            }
        }
    }
}

impl std::error::Error for ResolveError {}
