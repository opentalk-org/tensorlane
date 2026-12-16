//! Shared value contracts. No host paths, clocks, executors or runtime dependencies.
use serde::{Deserialize, Serialize};
pub use std::collections::{BTreeMap as Map, BTreeSet as Set};

mod graph;
mod plan;
mod ports;
pub use graph::*;
pub use plan::*;
pub use ports::*;

pub type Hash = String;
pub type RunId = String;
pub type CommitId = Hash;
pub type NodeId = LineageId;
pub type ActorId = Hash;
pub type PortId = String;
pub type SlotKey = String;
pub type BucketKey = String;

macro_rules! id {
    ($name:ident) => {
        #[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Hash);
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}
id!(LineageId);
id!(ArtifactId);

/// Domain separation and length prefixes prevent slot and value boundary collisions.
pub fn digest(domain: &str, values: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Hash {
    let mut hash = blake3::Hasher::new_derive_key("org.tensorlane.v1");
    let mut add = |b: &[u8]| {
        hash.update(&(b.len() as u64).to_le_bytes());
        hash.update(b);
    };
    add(domain.as_bytes());
    for v in values {
        add(v.as_ref());
    }
    hash.finalize().to_hex().to_string()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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
