//! Tokens and what they allow.
use std::sync::{Arc, PoisonError, RwLock};

use async_trait::async_trait;
use tl_core::{Hash, Map, Result, Set, digest, invalid};
use tl_run::{Caller, CommitId, Scope};

use crate::session::{DEFAULT_BRANCH, Quotas, check_pin};

/// What a token allows over the gateways.
#[derive(Clone, Debug)]
pub struct TokenGrant {
    pub principal: String,
    pub project: String,
    /// The branch of a client that names none.
    pub default_branch: String,
    /// The only version that the token reads, under the name of its branch. `scope` has to allow that branch.
    pub pinned_commit: Option<CommitId>,
    pub allowed_tables: Option<Set<String>>,
    pub scope: Arc<Scope>,
    pub quotas: Quotas,
    pub allow_telemetry: bool,
}

impl TokenGrant {
    pub fn full_access(principal: impl Into<String>, project: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            project: project.into(),
            default_branch: DEFAULT_BRANCH.into(),
            pinned_commit: None,
            allowed_tables: None,
            scope: Scope::everything(),
            quotas: Quotas::default(),
            allow_telemetry: true,
        }
    }

    /// The tables that the token of an app may read.
    pub fn of_app(caller: &Caller, project: impl Into<String>, default_branch: impl Into<String>) -> Self {
        Self {
            default_branch: default_branch.into(),
            allowed_tables: caller.scope.tables.clone(),
            scope: caller.scope.clone(),
            allow_telemetry: false,
            ..Self::full_access(caller.principal.clone(), project)
        }
    }
}

/// Whoever knows the tokens of a project. The gateways ask again for every query, so that a revoked or limited
/// token changes open connections too. Implementations should answer from memory.
#[async_trait]
pub trait TokenAuthenticator: Send + Sync {
    /// What a token allows now. `None` for one that is unknown, expired or revoked.
    async fn grant(&self, token: &str) -> Result<Option<TokenGrant>>;
}

/// Tokens of this process. It keeps their digests only.
#[derive(Default)]
pub struct TokenRegistry {
    grants: RwLock<Map<Hash, TokenGrant>>,
}

impl TokenRegistry {
    /// Add a token, or replace what a known one allows.
    pub fn register(&self, token: &str, grant: TokenGrant) -> Result<()> {
        if token.is_empty() {
            return Err(invalid("gateway token must not be empty"));
        }
        check_pin(grant.pinned_commit.as_deref())?;
        self.grants.write().unwrap_or_else(PoisonError::into_inner).insert(token_key(token), grant);
        Ok(())
    }

    /// Returns whether the token was known.
    pub fn revoke(&self, token: &str) -> bool {
        self.grants.write().unwrap_or_else(PoisonError::into_inner).remove(&token_key(token)).is_some()
    }
}

#[async_trait]
impl TokenAuthenticator for TokenRegistry {
    async fn grant(&self, token: &str) -> Result<Option<TokenGrant>> {
        Ok(self.grants.read().unwrap_or_else(PoisonError::into_inner).get(&token_key(token)).cloned())
    }
}

/// Name of a token in memory, from which nobody can tell the token.
pub(crate) fn token_key(token: &str) -> Hash {
    digest("tl-gateway/token/1", [token.as_bytes()])
}
