use thiserror::Error;

/// Errors every layer can raise. The three user-visible kinds keep their API names
/// (`RecipeConflict`, `VersionGone`, `PermissionDenied`) so the Python package maps them 1:1.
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
}

impl Error {
    /// The error's kind, as it travels in FGP `Error` messages.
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
        }
    }

    /// The error's text without its kind prefix.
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
            | Error::Protocol(m) => m.clone(),
            Error::Cancelled => String::new(),
            Error::Io(e) => e.to_string(),
        }
    }

    /// Rebuild an error received from another process.
    pub fn from_wire(kind: &str, text: &str) -> Error {
        let t = text.to_string();
        match kind {
            "RecipeConflict" => Error::RecipeConflict(t),
            "VersionGone" => Error::VersionGone(t),
            "PermissionDenied" => Error::PermissionDenied(t),
            "Definition" => Error::Definition(t),
            "Planning" => Error::Planning(t),
            "NotFound" => Error::NotFound(t),
            "Storage" => Error::Storage(t),
            "Catalog" => Error::Catalog(t),
            "Sql" => Error::Sql(t),
            "Worker" => Error::Worker(t),
            "Cancelled" => Error::Cancelled,
            "Io" => Error::Io(std::io::Error::other(t)),
            _ => Error::Protocol(t),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_round_trip_keeps_kind_and_text() {
        for e in [
            Error::RecipeConflict("a".into()),
            Error::VersionGone("b".into()),
            Error::PermissionDenied("c".into()),
            Error::Planning("d".into()),
            Error::Cancelled,
        ] {
            let back = Error::from_wire(e.kind(), &e.text());
            assert_eq!(back.to_string(), e.to_string());
        }
    }
}
