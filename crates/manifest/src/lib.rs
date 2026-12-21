//! Reads a TensorLane project's files: `tl.toml`, `tl.local.toml` and `tl.lock`.
//!
//! Each file parses from text into types that only hold valid values, so every rule is checked
//! here and errors point at the offending text.

mod local;
mod lock;
mod manifest;
mod values;

use std::fmt;
use std::ops::Range;

pub use local::{Local, Override, StoreLocation};
pub use lock::{Lock, Pin, Root};
pub use manifest::{Dep, DepStore, Manifest, Preset, Project, Python};
pub use toml::Spanned;
pub use values::{
    DepName, FileName, GitRef, GitSha, GitUrl, LocalPath, Name, RefPattern, RepoPath, Sha256, Target,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub message: String,
    /// Byte range in the file's text, when the TOML parser reports one.
    pub span: Option<Range<usize>>,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.span {
            Some(span) => write!(f, "{} at byte {}", self.message, span.start),
            None => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for Error {}

impl From<toml::de::Error> for Error {
    fn from(e: toml::de::Error) -> Self {
        Self { message: e.message().to_owned(), span: e.span() }
    }
}
