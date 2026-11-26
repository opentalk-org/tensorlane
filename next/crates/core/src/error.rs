use std::io::ErrorKind;

use thiserror::Error;

/// Errors every layer can raise. The user-visible kinds keep their API names
/// (`RecipeConflict`, `VersionGone`, `PermissionDenied`, ...) so the Python package maps them
/// 1:1. On the wire an error is its `kind()`, its `text()` and the ids of spec 2.1
/// (`WireError` in fg-protocol).
#[derive(Debug, Error)]
pub enum Error {
    #[error("RecipeConflict: {0}")]
    RecipeConflict(String),
    #[error("VersionGone: {0}")]
    VersionGone(String),
    #[error("PermissionDenied: {0}")]
    PermissionDenied(String),
    #[error("invalid definition: {0}")]
    Definition(String),
    #[error("planning error: {0}")]
    Planning(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("storage: {0}")]
    Storage(String),
    #[error("catalog: {0}")]
    Catalog(String),
    #[error("sql: {0}")]
    Sql(String),
    #[error("worker: {0}")]
    Worker(String),
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("cancelled")]
    Cancelled,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// A publish or lease of a fenced generation (spec 2.1, 6.5).
    #[error("Fenced")]
    Fenced,
    /// `_id`s already in the table or twice in one append; the first 10 ids (spec 2.1, 5.18).
    #[error("DuplicateId: {table}: {}", .ids.join(", "))]
    DuplicateId { table: String, ids: Vec<String> },
    /// The node's publish spill reached its disk budget (spec 2.1, 3.8, 7.15).
    #[error("PublishBufferFull: publish buffer full")]
    PublishBufferFull,
    /// `fg secret rm` reached a running job; the secret name (spec 2.1, 7.7).
    #[error("SecretRevoked: {0}")]
    SecretRevoked(String),
    /// A part's or edit's column type or value kind does not unify with the stored one (spec
    /// 2.1, 5.16, 5.17). `detail` is the whole text that names both types or kinds.
    #[error("TypeConflict: {detail}")]
    TypeConflict {
        table: String,
        column: String,
        detail: String,
    },
    /// Blob hashes whose `blobs.lance` Delete already committed; hex (spec 2.1, 5.41).
    #[error("BlobGone: {}", .ids.join(", "))]
    BlobGone { ids: Vec<String> },
    /// `submit` named a bundle the store lacks: the client uploads it and submits once more.
    #[error("BundleMissing: {hash}")]
    BundleMissing { hash: crate::Key },
    /// A failure a retry may cure: connection lost, timed out, HTTP 429 or 503 (spec 2.2).
    /// `status` is the HTTP status when there was one; the `Pipe` halves its window on
    /// 429/503 (spec 3.1).
    #[error("transient: {message}")]
    Transient {
        status: Option<u16>,
        message: String,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn storage(e: impl std::fmt::Display) -> Self {
        Error::Storage(e.to_string())
    }
    pub fn catalog(e: impl std::fmt::Display) -> Self {
        Error::Catalog(e.to_string())
    }
    pub fn sql(e: impl std::fmt::Display) -> Self {
        Error::Sql(e.to_string())
    }
    pub fn worker(e: impl std::fmt::Display) -> Self {
        Error::Worker(e.to_string())
    }
    pub fn protocol(e: impl std::fmt::Display) -> Self {
        Error::Protocol(e.to_string())
    }
    pub fn transient(status: Option<u16>, e: impl std::fmt::Display) -> Self {
        Error::Transient {
            status,
            message: e.to_string(),
        }
    }

    /// The error's kind, as it travels in `Message::Error.kind` and `WireError.error_type`.
    pub fn kind(&self) -> &'static str {
        match self {
            Error::RecipeConflict(_) => "RecipeConflict",
            Error::VersionGone(_) => "VersionGone",
            Error::PermissionDenied(_) => "PermissionDenied",
            Error::Definition(_) => "Definition",
            Error::Planning(_) => "Planning",
            Error::NotFound(_) => "NotFound",
            Error::Storage(_) => "Storage",
            Error::Catalog(_) => "Catalog",
            Error::Sql(_) => "Sql",
            Error::Worker(_) => "Worker",
            Error::Protocol(_) => "Protocol",
            Error::Cancelled => "Cancelled",
            Error::Io(_) => "Io",
            Error::Fenced => "Fenced",
            Error::DuplicateId { .. } => "DuplicateId",
            Error::PublishBufferFull => "PublishBufferFull",
            Error::SecretRevoked(_) => "SecretRevoked",
            Error::TypeConflict { .. } => "TypeConflict",
            Error::BlobGone { .. } => "BlobGone",
            Error::BundleMissing { .. } => "BundleMissing",
            Error::Transient { .. } => "Transient",
        }
    }

    /// The error's text without its kind prefix. Ids of `DuplicateId` and `BlobGone` travel
    /// in the wire error's `ids`, not here.
    pub fn text(&self) -> String {
        match self {
            Error::RecipeConflict(m)
            | Error::VersionGone(m)
            | Error::PermissionDenied(m)
            | Error::Definition(m)
            | Error::Planning(m)
            | Error::NotFound(m)
            | Error::Storage(m)
            | Error::Catalog(m)
            | Error::Sql(m)
            | Error::Worker(m)
            | Error::Protocol(m)
            | Error::SecretRevoked(m) => m.clone(),
            Error::Cancelled | Error::Fenced | Error::BlobGone { .. } => String::new(),
            Error::Io(e) => e.to_string(),
            Error::DuplicateId { table, .. } => table.clone(),
            Error::PublishBufferFull => "publish buffer full".to_string(),
            Error::TypeConflict { detail, .. } => detail.clone(),
            Error::BundleMissing { hash } => hash.to_hex(),
            Error::Transient { message, .. } => message.clone(),
        }
    }

    /// Spec 2.2: true for connection lost, timed out, HTTP 429 and HTTP 503.
    pub fn is_transient(&self) -> bool {
        match self {
            Error::Transient { .. } => true,
            Error::Io(e) => matches!(
                e.kind(),
                ErrorKind::ConnectionReset
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::BrokenPipe
                    | ErrorKind::UnexpectedEof
                    | ErrorKind::NotConnected
                    | ErrorKind::TimedOut
            ),
            _ => false,
        }
    }

    /// The store or peer said it is overloaded: the `Pipe` halves its window (spec 3.1).
    pub fn is_overload(&self) -> bool {
        matches!(
            self,
            Error::Transient {
                status: Some(429 | 503),
                ..
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_are_variant_names() {
        let dup = Error::DuplicateId {
            table: "t".into(),
            ids: vec!["a".into(), "b".into()],
        };
        assert_eq!(dup.kind(), "DuplicateId");
        assert_eq!(dup.text(), "t");
        assert_eq!(dup.to_string(), "DuplicateId: t: a, b");
        assert_eq!(Error::Fenced.kind(), "Fenced");
        assert_eq!(Error::Fenced.text(), "");
        let tc = Error::TypeConflict {
            table: "t".into(),
            column: "c".into(),
            detail: "column c of t holds int values but the table stores str values".into(),
        };
        assert_eq!(
            tc.text(),
            "column c of t holds int values but the table stores str values"
        );
    }

    #[test]
    fn transient_errors_are_connection_loss_timeouts_429_and_503() {
        assert!(Error::transient(Some(503), "slow down").is_transient());
        assert!(Error::transient(Some(429), "slow down").is_overload());
        assert!(!Error::transient(None, "reset").is_overload());
        assert!(Error::Io(std::io::Error::from(ErrorKind::ConnectionReset)).is_transient());
        assert!(Error::Io(std::io::Error::from(ErrorKind::TimedOut)).is_transient());
        assert!(!Error::Io(std::io::Error::from(ErrorKind::NotFound)).is_transient());
        assert!(!Error::Storage("x".into()).is_transient());
        assert!(!Error::Fenced.is_transient());
    }
}
