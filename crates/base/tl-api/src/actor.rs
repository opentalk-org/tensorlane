use serde::{Deserialize, Serialize};

/// The owner resolves the declaration. No client-supplied module or method.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenActor<S = tl_run::Preview> {
    pub lifetime: String,
    /// Whether the lifetime has a recorded state. None where a call was cut
    /// off, so that only the owner knows.
    pub resume: Option<bool>,
    pub name: String,
    #[serde(default)]
    pub source: S,
    pub branch: Option<String>,
    pub user_branch: Option<String>,
    #[serde(default)]
    pub locked: bool,
}

impl<S> OpenActor<S> {
    pub fn with<T>(self, change: impl FnOnce(S) -> T) -> OpenActor<T> {
        OpenActor {
            lifetime: self.lifetime,
            resume: self.resume,
            name: self.name,
            source: change(self.source),
            branch: self.branch,
            user_branch: self.user_branch,
            locked: self.locked,
        }
    }
}

/// Private ticket, consumed only by the authenticated client.
#[derive(Serialize, Deserialize)]
pub struct ActorPeer {
    pub address: String,
    pub ticket: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<Box<ActorRoute>>,
}

#[derive(Serialize, Deserialize)]
pub struct ActorRoute {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
    pub verifier: [u8; 32],
    pub other: String,
    pub scope: String,
    pub signature: String,
    pub expires_at_s: u64,
}

impl std::fmt::Debug for ActorPeer {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("ActorPeer(..)")
    }
}
