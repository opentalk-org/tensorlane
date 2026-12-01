//! Pure layouts defined once: ids, positions, keys, file formats, catalog rows, messages, errors,
//! config. No I/O.

#[cfg(debug_assertions)]
extern crate fg_deps_dylib;

pub mod config;
pub mod fleet;
pub mod formats;
pub mod frame;
pub mod ids;
pub mod lease;
pub mod part;
pub mod record;
pub mod rpc;
pub mod wire;

pub use config::{Config, Mode};
pub use formats::Loc;

/// What callers branch on: the user's mistake, a missing name, memory, a retryable fault, a
/// permanent fault, bytes that do not decode, a refused plan, a recipe conflict, a collected
/// version or a denied access. Python sees `Plan` as `PlanningError`, `Conflict` as
/// `RecipeConflict`, `Gone` as `VersionGone`, `Denied` as `PermissionDenied`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("out of memory: {0}")]
    Oom(String),
    #[error("{0}")]
    Transient(String),
    #[error("{0}")]
    Failed(String),
    #[error("corrupt {0}")]
    Corrupt(String),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("{0}")]
    Plan(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Gone(String),
    #[error("permission denied: {0}")]
    Denied(String),
}

/// `Error` ↔ `wire::ErrorKind`: each message variant maps to its namesake; `Arrow` arrives as `Failed`.
macro_rules! kinds {
    ($($v:ident),*) => {
        impl Error {
            /// The wire form of an error answer (`Msg::Failed`).
            pub fn failure(&self) -> wire::Failure {
                let (kind, message) = match self {
                    Error::Arrow(e) => (wire::ErrorKind::Arrow, e.to_string()),
                    $(Error::$v(m) => (wire::ErrorKind::$v, m.clone()),)*
                };
                wire::Failure { kind, message: user_text(&message) }
            }
        }
        impl From<wire::Failure> for Error {
            fn from(f: wire::Failure) -> Error {
                match f.kind {
                    wire::ErrorKind::Arrow => Error::Failed(f.message),
                    $(wire::ErrorKind::$v => Error::$v(f.message),)*
                }
            }
        }
    };
}
kinds!(Invalid, NotFound, Oom, Transient, Failed, Corrupt, Plan, Conflict, Gone, Denied);

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// `message` as a user reads it: no internal columns (`__fg_*`, `_pos`) in a "Valid fields are"
/// list, no source paths, no Rust error-kind prefixes. Every error leaving the runtime passes here
/// once (`Error::failure`, the Python client).
pub fn user_text(message: &str) -> String {
    const LIST: &str = "Valid fields are ";
    let (mut out, mut rest) = (String::new(), message);
    while let Some(i) = rest.find(LIST) {
        out.push_str(&rest[..i + LIST.len()]);
        rest = &rest[i + LIST.len()..];
        let end = list_end(rest);
        let name = |f: &&str| f.rsplit('.').next().unwrap_or_default().trim_matches('"').to_owned();
        let kept: Vec<&str> = rest[..end]
            .split(", ")
            .filter(|f| !(name(f).starts_with("__fg_") || name(f) == "_pos"))
            .collect();
        out.push_str(&kept.join(", "));
        rest = &rest[end..];
    }
    out.push_str(rest);
    for kind in
        ["Arrow error: ", "Invalid argument error: ", "Lance error: ", "Internal error: ", "External error: "]
    {
        out = out.replace(kind, "");
    }
    let path = |w: &str| {
        w.contains(".cargo/")
            || w.contains("/rustc/")
            || w.split_once(".rs:").is_some_and(|(_, n)| n.starts_with(|c: char| c.is_ascii_digit()))
    };
    let line = |l: &str| {
        let words: Vec<&str> = l.split(' ').collect();
        let dropped =
            |i: usize| path(words[i]) || (words[i] == "at" && words.get(i + 1).is_some_and(|w| path(w)));
        (0..words.len()).filter(|&i| !dropped(i)).map(|i| words[i]).collect::<Vec<_>>().join(" ")
    };
    out.split('\n').map(line).collect::<Vec<_>>().join("\n")
}

/// Where a "Valid fields are" list ends: its first `.` outside quotes before whitespace or the end.
fn list_end(s: &str) -> usize {
    let mut quoted = false;
    for (i, c) in s.char_indices() {
        quoted ^= c == '"';
        if c == '.' && !quoted && s[i + 1..].chars().next().is_none_or(char::is_whitespace) {
            return i;
        }
    }
    s.len()
}

#[cfg(test)]
#[path = "tests/lib.rs"]
mod tests;
