//! Shared errors, hashing, ordered collections and repository path checks.
//! Pure functions and values. Path checks never open files.
#![forbid(unsafe_code)]
use serde::{Deserialize, Serialize};

pub use std::collections::{BTreeMap as Map, BTreeSet as Set};

pub type Hash = String;

/// Hash a length-framed sequence without collecting its fields in memory.
pub struct Digest(blake3::Hasher);

impl Digest {
    pub fn new(domain: &str) -> Self {
        let mut state = Self(blake3::Hasher::new_derive_key("org.tensorlane.v1"));
        state.add(domain.as_bytes());
        state
    }

    pub fn add(&mut self, field: &[u8]) {
        self.0.update(&(field.len() as u64).to_le_bytes());
        self.0.update(field);
    }

    pub fn finish(self) -> Hash {
        self.0.finalize().to_hex().to_string()
    }
}

pub fn digest(domain: &str, values: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hash {
    let mut hash = Digest::new(domain);
    for v in values {
        hash.add(v.as_ref());
    }
    hash.finish()
}

/// Unkeyed BLAKE3 content hash matching 52-byte blob descriptor prefixes.
pub fn raw_hash(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Error {
    Definition(#[serde(serialize_with = "serialize_message")] String),
    Schema(#[serde(serialize_with = "serialize_message")] String),
    Planning(#[serde(serialize_with = "serialize_message")] String),
    PlanStale,
    VersionGone(#[serde(serialize_with = "serialize_message")] String),
    PermissionDenied(#[serde(serialize_with = "serialize_message")] String),
    NotFound(#[serde(serialize_with = "serialize_message")] String),
    Runtime(#[serde(serialize_with = "serialize_message")] String),
    /// Try again after this many milliseconds.
    RateLimited(u64),
    /// A worker invocation failed before returning any result.
    Call(#[serde(serialize_with = "serialize_message")] String),
}
pub type Result<T> = std::result::Result<T, Error>;
// Foreign diagnostics may include an absolute path or a source excerpt.
// Preserve the leading repository site and omit the untrusted tail. The
// only line breaks kept are a worker traceback's: one `TRACEBACK` marker,
// then call-site lines indented by two spaces. Every other character in
// them passes the same checks.
fn public_message(message: &str) -> std::borrow::Cow<'_, str> {
    let mut boundary = true;
    let mut frames = None::<usize>;
    for (i, c) in message.char_indices() {
        if frames.is_some_and(|end| i < end) {
            continue;
        }
        if c == '\n' && frames.is_none() && message[i..].starts_with(TRACEBACK) {
            frames = Some(i + TRACEBACK.len());
            continue;
        }
        if c == '\n' && frames.is_some() && message[i + 1..].starts_with("  ") {
            boundary = true;
            continue;
        }
        if matches!(c, '\n' | '\r' | '\0' | '\\') || (c == '/' && boundary) {
            return format!("{}[redacted]", &message[..i]).into();
        }
        boundary = c.is_whitespace() || matches!(c, ':' | '=' | '\'' | '"' | '`' | '(' | '[' | '<' | '{');
    }
    message.into()
}
fn serialize_message<S: serde::Serializer>(
    message: &str,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serializer.serialize_str(&public_message(message))
}
impl Error {
    /// Stable category for clients. Diagnostic text can vary by provider.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Definition(_) => "Definition",
            Self::Schema(_) => "Schema",
            Self::Planning(_) => "Planning",
            Self::PlanStale => "PlanStale",
            Self::VersionGone(_) => "VersionGone",
            Self::PermissionDenied(_) => "PermissionDenied",
            Self::NotFound(_) => "NotFound",
            Self::RateLimited(_) => "RateLimited",
            Self::Runtime(_) | Self::Call(_) => "Runtime",
        }
    }

    pub fn context(mut self, site: &str) -> Self {
        match &mut self {
            Self::PlanStale | Self::RateLimited(_) => (),
            Self::Definition(m)
            | Self::Schema(m)
            | Self::Planning(m)
            | Self::VersionGone(m)
            | Self::PermissionDenied(m)
            | Self::NotFound(m)
            | Self::Call(m)
            | Self::Runtime(m) => {
                *m = format!("{site}: {m}");
            }
        }
        self
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::PlanStale => f.write_str("PlanStale"),
            Self::RateLimited(ms) => write!(f, "too many requests; try again in {ms} ms"),
            Self::VersionGone(m) => write!(f, "VersionGone: {}", public_message(m)),
            Self::Definition(m)
            | Self::Schema(m)
            | Self::Planning(m)
            | Self::PermissionDenied(m)
            | Self::NotFound(m)
            | Self::Call(m)
            | Self::Runtime(m) => f.write_str(&public_message(m)),
        }
    }
}
impl std::error::Error for Error {}
// Result termination and nested diagnostics also use Debug.
impl std::fmt::Debug for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
/// Separates a worker diagnostic's one-line message from its call sites,
/// one per line and indented by two spaces, as `tensorlane/_diagnostic.py`
/// writes them: `ValueError: x` + `TRACEBACK` + `  a.py:3 in f\n  b.py:9 in g`.
pub const TRACEBACK: &str = "\nTraceback (most recent call last):\n";

/// Split a diagnostic into its message and, when present, the call-site
/// lines after the traceback marker.
pub fn traceback(message: &str) -> (&str, Option<&str>) {
    match message.split_once(TRACEBACK) {
        Some((title, frames)) => (title, Some(frames)),
        None => (message, None),
    }
}

pub fn invalid(msg: impl Into<String>) -> Error {
    Error::Definition(msg.into())
}
pub fn runtime(e: impl std::fmt::Display) -> Error {
    Error::Runtime(e.to_string())
}

/// Validate virtual source paths independently of the host platform.
pub fn repo_path(path: &str) -> Result<&str> {
    if path.contains(['\\', ':', '\0'])
        || path.split('/').any(|p| matches!(p, "" | "." | ".." | ".git" | ".tensorlane"))
    {
        return Err(invalid("expected a repository-relative path"));
    }
    Ok(path)
}

#[test]
fn only_a_worker_traceback_keeps_its_line_breaks() {
    let shown = |m: &str| Error::Call(m.into()).to_string();
    let traced = "ValueError: bad clip\nTraceback (most recent call last):\n  ops.py:3 in decode\n  codec.py:9 in read";
    assert_eq!(shown(traced), traced);
    assert_eq!(
        traceback(traced),
        ("ValueError: bad clip", Some("  ops.py:3 in decode\n  codec.py:9 in read"))
    );
    assert_eq!(shown("ValueError: x\n    secret = 1"), "ValueError: x[redacted]");
    assert_eq!(
        shown("ValueError: x\nTraceback (most recent call last):\n  /home/me/ops.py:3 in f"),
        "ValueError: x\nTraceback (most recent call last):\n  [redacted]"
    );
    assert_eq!(
        shown("ValueError: x\nTraceback (most recent call last):\n  ops.py:3 in f\nsource line"),
        "ValueError: x\nTraceback (most recent call last):\n  ops.py:3 in f[redacted]"
    );
}
