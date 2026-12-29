//! Failures as every SDK names them (sdks/rust/README.md, Errors).
use tl_api::{About, Fault};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Definition,
    Schema,
    Planning,
    PermissionDenied,
    NotFound,
    PlanStale,
    VersionGone,
    RateLimited,
    /// A worker or the store failed.
    Execution,
    /// An actor's method raised. `Error::raised` is the exception's own name.
    Actor,
    /// No answer.
    ConnectionLost,
}

#[derive(Clone, Debug)]
pub struct Error {
    pub kind: Kind,
    pub message: String,
    /// The table, column, operation and run, where known.
    pub about: Box<About>,
    pub retry_after_ms: Option<u64>,
    /// Marks a change or an actor call that was cut off after it was sent.
    pub may_have_happened: bool,
    pub raised: Option<String>,
}

impl Error {
    pub(crate) fn new(kind: Kind, message: impl Into<String>) -> Self {
        Error {
            kind,
            message: message.into(),
            about: Box::default(),
            retry_after_ms: None,
            may_have_happened: false,
            raised: None,
        }
    }
    pub(crate) fn lost(message: impl Into<String>, may_have_happened: bool) -> Self {
        Error { may_have_happened, ..Self::new(Kind::ConnectionLost, message) }
    }
}

impl From<Fault> for Error {
    fn from(fault: Fault) -> Self {
        let kind = match fault.code.as_str() {
            "Definition" => Kind::Definition,
            "Schema" => Kind::Schema,
            "Planning" => Kind::Planning,
            "PermissionDenied" => Kind::PermissionDenied,
            "NotFound" => Kind::NotFound,
            "PlanStale" => Kind::PlanStale,
            "VersionGone" => Kind::VersionGone,
            "RateLimited" => Kind::RateLimited,
            _ => Kind::Execution,
        };
        Error {
            about: Box::new(fault.about),
            retry_after_ms: fault.retry_after_ms,
            ..Self::new(kind, fault.message)
        }
    }
}

/// What is sent or received is not what its type says.
impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::new(Kind::Schema, error.to_string())
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
