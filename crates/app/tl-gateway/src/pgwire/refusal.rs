//! What a client learns about a failure.
use tl_core::Error;

use crate::sql::SqlGuardError;

pub(super) struct Refusal {
    pub sqlstate: &'static str,
    pub message: String,
}

impl Refusal {
    pub fn new(sqlstate: &'static str, message: impl Into<String>) -> Self {
        Self { sqlstate, message: message.into() }
    }
}

impl From<SqlGuardError> for Refusal {
    fn from(error: SqlGuardError) -> Self {
        Self::new(error.sqlstate, error.message)
    }
}

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        let sqlstate = match &error {
            Error::PermissionDenied(_) => "42501",
            Error::NotFound(_) | Error::VersionGone(_) => "42P01",
            Error::Definition(_) | Error::Schema(_) | Error::Planning(_) => "42601",
            Error::RateLimited(_) => "53400",
            Error::Runtime(message) if message.contains("timed out") => "57014",
            Error::Runtime(message) if message.contains("budget exceeded") => "54000",
            Error::Runtime(_) | Error::Call(_) | Error::PlanStale => "XX000",
        };
        Self::new(sqlstate, error.to_string())
    }
}
