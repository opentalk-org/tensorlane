//! Ids. Text forms: `job-<n>`, `call-<n>`, `g<n>`, fragments `f<n>`, cell runs `c<n>`, with `n` in
//! decimal without leading zeros; ids order by number.

use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct TableId(pub u64);

/// A file id from a generation's id block; one id space for fragments, cell runs and packs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct FileId(pub u64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct JobId(pub u64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct CallId(pub u64);

/// A lease generation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct GenId(pub u64);

/// The object name of a file.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FileName {
    Fragment(FileId),
    Cells(FileId),
}

/// A row address: Lance's `fragment << 32 | offset`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RowAddr(u64);

impl RowAddr {
    /// Panics when `file` does not fit Lance's 32-bit fragment id.
    pub fn new(file: FileId, offset: u32) -> RowAddr {
        let file = u32::try_from(file.0).expect("fragment id over u32");
        RowAddr(u64::from(file) << 32 | u64::from(offset))
    }
    pub fn file(self) -> FileId {
        FileId(self.0 >> 32)
    }
    pub fn offset(self) -> u32 {
        self.0 as u32
    }
}

impl From<RowAddr> for u64 {
    fn from(a: RowAddr) -> u64 {
        a.0
    }
}

/// A decimal without sign or leading zeros, so each id has one text form.
fn number(s: &str) -> Option<u64> {
    let n: u64 = s.parse().ok()?;
    (n.to_string() == s).then_some(n)
}

fn bad(s: &str) -> Error {
    Error::Invalid(format!("not an id: {s:?}"))
}

macro_rules! text_id {
    ($t:ident, $prefix:literal) => {
        impl fmt::Display for $t {
            fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, concat!($prefix, "{}"), self.0)
            }
        }
        impl FromStr for $t {
            type Err = Error;
            fn from_str(s: &str) -> Result<$t> {
                s.strip_prefix($prefix)
                    .and_then(number)
                    .map($t)
                    .ok_or_else(|| bad(s))
            }
        }
        impl From<$t> for String {
            fn from(id: $t) -> String {
                id.to_string()
            }
        }
        impl TryFrom<String> for $t {
            type Error = Error;
            fn try_from(s: String) -> Result<$t> {
                s.parse()
            }
        }
    };
}
text_id!(JobId, "job-");
text_id!(CallId, "call-");
text_id!(GenId, "g");

impl fmt::Display for FileName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FileName::Fragment(id) => write!(f, "f{}", id.0),
            FileName::Cells(id) => write!(f, "c{}", id.0),
        }
    }
}

impl FromStr for FileName {
    type Err = Error;
    fn from_str(s: &str) -> Result<FileName> {
        let (kind, n) = s.split_at_checked(1).ok_or_else(|| bad(s))?;
        let id = FileId(number(n).ok_or_else(|| bad(s))?);
        match kind {
            "f" => Ok(FileName::Fragment(id)),
            "c" => Ok(FileName::Cells(id)),
            _ => Err(bad(s)),
        }
    }
}

#[cfg(test)]
mod tests;
