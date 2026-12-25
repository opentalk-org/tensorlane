//! A change that a client may send again when its answer was lost.
use crate::{CommitId, RunId};
use serde::{Deserialize, Serialize};
use tl_core::{Hash, digest};

/// Names one change of one caller. Repeating it returns the first answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Once {
    pub id: Hash,
    /// What was asked, so that a key is never answered for another request.
    pub request: Hash,
}

impl Once {
    /// The body may hold a secret. The key makes its digest useless for
    /// guessing, because the key itself is stored nowhere.
    pub fn new(principal: &str, key: &str, operation: &str, body: &[u8]) -> Self {
        Once {
            id: digest("once", [principal, key]),
            request: digest("once-request", [key.as_bytes(), operation.as_bytes(), body]),
        }
    }
}

/// What the first request did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Edited {
        commit: CommitId,
        rows: u64,
    },
    Run(RunId),
    /// A created token. Its secret is stored nowhere, so a repeat replaces it.
    Token(String),
    /// The whole answer of any other change, as it was sent.
    Lines(String),
}
