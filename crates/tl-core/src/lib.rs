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
}
pub type Result<T> = std::result::Result<T, Error>;
// Foreign diagnostics may include an absolute path or a source excerpt.
// Preserve the leading repository site and omit the untrusted tail.
fn public_message(message: &str) -> std::borrow::Cow<'_, str> {
    let mut boundary = true;
    for (i, c) in message.char_indices() {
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
    pub fn context(mut self, site: &str) -> Self {
        match &mut self {
            Self::PlanStale => (),
            Self::Definition(m)
            | Self::Schema(m)
            | Self::Planning(m)
            | Self::VersionGone(m)
            | Self::PermissionDenied(m)
            | Self::NotFound(m)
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
            Self::VersionGone(m) => write!(f, "VersionGone: {}", public_message(m)),
            Self::Definition(m)
            | Self::Schema(m)
            | Self::Planning(m)
            | Self::PermissionDenied(m)
            | Self::NotFound(m)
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
