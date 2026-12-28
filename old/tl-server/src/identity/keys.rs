//! The tokens and secrets of one project, local or hosted. A token's ID is
//! a hash of its secret and nothing else about the secret is stored.
use super::{Control, denied, files::Files, meter::Meters, replace, token};
use crate::secret;
use serde::{Deserialize, Serialize};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tl_api::{Access, Token, Tokens};
use tl_core::{Error, Map, Result, Set, digest, invalid, runtime};
use tokio::sync::watch;

const RECORD_BYTES: usize = 64 << 10;

pub(crate) struct Keys {
    root: PathBuf,
    /// The bootstrap token's ID and the scope of a hosted project's secrets.
    hosted: Option<(String, String)>,
    control: Option<Control>,
    changes: watch::Sender<()>,
    meters: Meters,
    pub(crate) files: Arc<Files>,
}

/// Older records, for roles, shares and apps, have another form.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    token: Token,
}

fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |now| now.as_secs())
}

fn is_id(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The ID, and the principal, of whoever presents this secret.
pub(crate) fn identify(secret: &str) -> String {
    digest("principal", [secret])
}

/// A stored record of any version: one this version cannot read allows
/// nothing, and an operator replaces it before an upgrade.
pub(crate) fn verify_record(record: &[u8]) -> Result<()> {
    serde_json::from_slice::<serde::de::IgnoredAny>(record).map(|_| ()).map_err(|_| denied())
}

impl Keys {
    pub(crate) fn local(store: &Path) -> Self {
        Self::at(store.join("tokens"), None)
    }

    pub(super) fn hosted(root: PathBuf, bootstrap: String, scope: String) -> Self {
        Self::at(root, Some((bootstrap, scope)))
    }

    fn at(root: PathBuf, hosted: Option<(String, String)>) -> Self {
        let changes = watch::channel(()).0;
        Keys { root, hosted, control: None, changes, meters: Meters::default(), files: Arc::default() }
    }

    pub(super) fn attach(&mut self, control: Control) {
        self.control = Some(control);
    }

    pub(super) fn control(&self) -> Option<&Control> {
        self.control.as_ref()
    }

    fn load(&self, id: &str) -> Result<Token> {
        let bytes = match &self.control {
            Some(db) => db.role(id)?.ok_or_else(denied)?,
            None => fs::read(self.root.join(super::grant_name(id))).map_err(|_| denied())?,
        };
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| denied())?;
        if record.token.id != id {
            return Err(denied());
        }
        Ok(record.token)
    }

    fn save(&self, id: &str, record: Option<&Record>) -> Result<()> {
        let bytes = serde_json::to_vec(&record).map_err(runtime)?;
        if bytes.len() > RECORD_BYTES {
            return Err(invalid("a token's lists may hold at most 64 KiB"));
        }
        let saved = match &self.control {
            Some(db) => db.issue(id, &bytes),
            None => {
                fs::DirBuilder::new().mode(0o700).recursive(true).create(&self.root).map_err(runtime)?;
                replace(&self.root, &super::grant_name(id), &bytes)
            }
        };
        self.changes.send_replace(());
        if record.is_none() {
            self.meters.forget(id);
            self.files.forget(id);
        }
        saved
    }

    /// What the token of this ID allows now.
    pub(crate) fn token(&self, id: &str) -> Result<Arc<Access>> {
        if self.hosted.as_ref().is_some_and(|(bootstrap, _)| bootstrap == id) {
            return Ok(Arc::new(Access::everything()));
        }
        if !is_id(id) {
            return Err(denied());
        }
        let access = self.load(id)?.access;
        if access.expired(now_s()) {
            return Err(Error::PermissionDenied("this token has expired".into()));
        }
        Ok(Arc::new(access))
    }

    /// What the token of this ID allows, if that covers `ask`. Every request
    /// and every operation of a `tl` session passes here once.
    pub(crate) fn admit(&self, id: &str, ask: crate::Ask<'_>) -> Result<Access> {
        let access = self.token(id)?;
        if matches!(ask, crate::Ask::Operation(_)) {
            self.meters.request(id, &access.limits)?;
        }
        ask.check(&access)?;
        Ok(Arc::unwrap_or_clone(access))
    }

    /// Count an upload, once its token may send more.
    pub(crate) async fn upload(&self, caller: &tl_run::Caller, bytes: u64) {
        self.meters.upload(&caller.principal, &caller.scope.limits, bytes).await;
    }

    /// The holder of a secret a request presents, which came from a page of
    /// `origin` when a browser sent it from another site.
    pub(crate) fn present(&self, secret: &str, origin: Option<&str>) -> Result<(String, Arc<Access>)> {
        let id = identify(secret);
        let access = self.token(&id)?;
        if let Some(origin) = origin
            && !access.origins.contains(origin)
        {
            return Err(Error::PermissionDenied(format!("this token does not work in pages of {origin}")));
        }
        Ok((id, access))
    }

    /// The principal of the token in a request's `Authorization` header.
    pub(crate) fn sent(&self, headers: &hyper::HeaderMap, origin: Option<&str>) -> Result<String> {
        let secret = crate::session::ui::bearer(headers).ok_or_else(denied)?;
        Ok(self.present(secret, origin)?.0)
    }

    /// Resolves with the reason once `id` stops working. An account that
    /// uses no token waits forever.
    pub(crate) async fn revoked(&self, id: &str) -> Error {
        // Subscribe before the first check, so no change falls between.
        let mut changes = self.changes.subscribe();
        if !is_id(id) {
            return std::future::pending().await;
        }
        loop {
            let ends = match self.token(id) {
                Ok(access) => access.expires_at_s.map(|at| Duration::from_secs(at.saturating_sub(now_s()))),
                Err(error) => return error,
            };
            let expiry = async {
                match ends {
                    // The clock of a token counts whole seconds.
                    Some(left) => tokio::time::sleep(left.max(Duration::from_millis(100))).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                changed = changes.changed() => if changed.is_err() { return denied() },
                () = expiry => {}
            }
        }
    }

    fn all(&self) -> Result<Vec<Token>> {
        let mut tokens = Vec::new();
        let mut keep = |bytes: &[u8]| {
            if let Ok(Some(record)) = serde_json::from_slice::<Option<Record>>(bytes) {
                tokens.push(record.token);
            }
        };
        if let Some(db) = &self.control {
            db.visit_grants(|_, bytes| {
                keep(&bytes);
                Ok(())
            })?;
        } else {
            let entries = match fs::read_dir(&self.root) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(tokens),
                Err(e) => return Err(runtime(e)),
            };
            for entry in entries {
                let entry = entry.map_err(runtime)?;
                if entry.file_name().to_str().is_some_and(|name| name.starts_with("grant-")) {
                    keep(&fs::read(entry.path()).map_err(runtime)?);
                }
            }
        }
        tokens.sort_by(|a, b| (&a.name, a.created_at_s, &a.id).cmp(&(&b.name, b.created_at_s, &b.id)));
        Ok(tokens)
    }

    pub(crate) fn create(&self, name: String, access: Access) -> Result<(Token, String)> {
        if name.is_empty() || name.len() > 128 || is_id(&name) || name.chars().any(char::is_control) {
            return Err(invalid("a token's name has 1 to 128 printable characters"));
        }
        access.check()?;
        if access.expired(now_s()) {
            return Err(invalid("this token would already have expired"));
        }
        let secret = format!("tl_{}", token()?);
        let token = Token { id: identify(&secret), name, access, created_at_s: now_s() };
        self.save(&token.id, Some(&Record { token: token.clone() }))?;
        Ok((token, secret))
    }

    /// Remove a token whose secret never reached its creator.
    pub(crate) fn forget(&self, id: &str) -> Result<()> {
        self.save(id, None)
    }

    /// What a principal may do now. The account that runs a local owner
    /// uses no token and may do everything.
    pub(crate) fn access(&self, principal: &str) -> Result<Arc<Access>> {
        if self.hosted.is_none() && !is_id(principal) {
            return Ok(Arc::new(Access::everything()));
        }
        self.token(principal)
    }

    pub(crate) fn tokens(&self, principal: &str, request: Tokens) -> Result<tl_api::Reply> {
        use tl_api::Reply;
        self.access(principal)?.manages()?;
        match request {
            Tokens::List => Ok(Reply::Tokens(self.all()?)),
            Tokens::Create { name, preset, mut access } => {
                if let Some(preset) = preset {
                    access.add(&preset)?;
                }
                let (token, secret) = self.create(name, *access)?;
                Ok(Reply::Token { token: Box::new(token), secret })
            }
            Tokens::Revoke { token } => {
                let mut revoked = self.all()?;
                revoked.retain(|known| known.id == token || known.name == token);
                if revoked.is_empty() {
                    return Err(Error::NotFound(format!("no token {token:?}")));
                }
                revoked.iter().try_for_each(|token| self.save(&token.id, None))?;
                Ok(Reply::Tokens(revoked))
            }
        }
    }

    /// The values a run's workers receive. The owner has checked that the
    /// caller may use them.
    pub(crate) fn grants(&self, names: &Set<&str>) -> Result<Arc<Map<String, tl_job::SecretGrant>>> {
        match &self.hosted {
            _ if names.is_empty() => Ok(Arc::default()),
            Some((_, scope)) => secret::resolve(&self.root, scope, names, self.control.as_ref()),
            None => secret::lookup(names),
        }
    }

    pub(crate) fn secrets(&self, request: tl_api::Secrets) -> Result<tl_api::Reply> {
        use tl_api::{Reply, Secrets};
        let manage = |action: &str, name: &str, value: Option<&str>| match &self.hosted {
            Some((_, scope)) => secret::manage(&self.root, scope, action, name, value, self.control.as_ref()),
            None => secret::local(action, name, value),
        };
        match request {
            Secrets::List => manage("ls", "", None).map(Reply::Secrets),
            Secrets::Set { name, value } => manage("set", &name, Some(&value)).map(|_| Reply::Done),
            Secrets::Remove { name } => manage("rm", &name, None).map(|_| Reply::Done),
            Secrets::Get { name } => {
                let values = self.grants(&Set::from([name.as_str()]));
                let value = values?.get(&name).map(|grant| grant.value.clone());
                value.map(Reply::Secret).ok_or_else(|| Error::NotFound(format!("no secret {name:?}")))
            }
        }
    }

    pub(super) fn validate(&self) -> Result<()> {
        match &self.hosted {
            Some((_, scope)) => secret::validate(&self.root, scope, self.control.as_ref()),
            None => secret::check(),
        }
    }
}

#[cfg(test)]
#[path = "tests/keys.rs"]
mod tests;
