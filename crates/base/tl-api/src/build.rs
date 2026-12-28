//! The build identity a local owner names in its handshake. A client that
//! would launch a different binary asks an idle owner to step down instead
//! of being served by older code.
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Build {
    pub version: String,
    /// Identifies the executable file (its file, not its content): equal only
    /// for the same file, so every rebuild is a different build.
    pub id: String,
}

impl Build {
    pub fn new(id: String) -> Self {
        Build { version: env!("CARGO_PKG_VERSION").into(), id }
    }
}

impl std::fmt::Display for Build {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tl {} (build {})", self.version, self.id)
    }
}
