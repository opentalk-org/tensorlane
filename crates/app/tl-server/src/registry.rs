//! The tokens of all projects. One sealed document holds them, so that every replica admits and refuses the
//! same callers, and none of them has to ask another.
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use ring::hmac;
use serde::{Deserialize, Serialize};
use tl_api::{Access, Token};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_run::StoreId;

use crate::control::{ControlStore, Document};
use crate::sealing::{Kek, hex, random, unhex};

const PREFIX: &str = "tl_";

/// Objects that a worker without storage credentials may reach through the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectScope {
    /// Whole path segments. An object is in it if its key starts with them.
    pub prefix: String,
    pub write: bool,
}

/// A stored token. Its secret is not here, only what proves it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    token: Token,
    project: StoreId,
    /// Keyed hash of the secret.
    proof: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    objects: Option<ObjectScope>,
    /// The connection that keeps the token of an app. Only this one renews or withdraws it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<String>,
    /// The request that made it, so that a repeated one replaces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    once: Option<Once>,
}

/// A repeatable request.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Once {
    id: Hash,
    request: Hash,
}

/// A token that lasts as long as one connection of its app.
#[derive(Clone)]
pub(crate) struct Lease {
    pub secret: String,
    id: String,
    /// Tells this connection from any other that has the same token.
    generation: String,
}

/// Who presents a secret, and what that allows.
#[derive(Clone)]
pub(crate) struct Credential {
    pub principal: String,
    /// `None` for the operator and for visitors, who have all projects.
    pub project: Option<StoreId>,
    pub access: Arc<Access>,
    pub objects: Option<ObjectScope>,
    /// Whoever comes without a token where that is allowed.
    pub visitor: bool,
}

impl Credential {
    /// Whether it is the token of whoever runs the server.
    pub fn operator(&self) -> bool {
        self.project.is_none() && self.objects.is_none() && !self.visitor
    }

    /// Whether it is for the project with this store. One without a store is only for the operator.
    pub fn covers(&self, store: Option<&StoreId>) -> bool {
        self.project.as_ref().is_none_or(|project| Some(project) == store)
    }
}

pub struct Registry {
    tokens: Document<Map<String, Record>>,
    signer: hmac::Key,
    /// The principal and the proof of the operator's token.
    operator: Option<(String, Vec<u8>)>,
}

pub(crate) fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |now| now.as_secs())
}

/// The ID, and the principal, of whoever presents this secret. Secrets are random, so it gives nothing away.
fn identify(secret: &str) -> String {
    digest("principal", [secret])
}

fn new_secret() -> Result<String> {
    Ok(format!("{PREFIX}{}", hex(&random::<32>()?)))
}

fn well_formed(secret: &str) -> bool {
    secret.strip_prefix(PREFIX).and_then(unhex).is_some_and(|bytes| bytes.len() == 32)
}

impl Registry {
    /// `operator` is the secret of a token that may do everything in every project. It is for the first setup,
    /// and only the operator's configuration can withdraw it.
    pub fn new(control: Arc<dyn ControlStore>, kek: &Kek, operator: Option<&str>) -> Result<Self> {
        let signer = kek.signer("token-proof")?;
        let proven = |secret: &str| {
            if secret.len() < 32 {
                return Err(invalid("the operator's token needs at least 32 characters"));
            }
            Ok((identify(secret), hmac::sign(&signer, secret.as_bytes()).as_ref().to_vec()))
        };
        let operator = operator.map(proven).transpose()?;
        let tokens = Document::new(control, kek.clone(), "tokens", "server".into());
        Ok(Self { tokens, signer, operator })
    }

    /// Whom a secret belongs to, or nothing for one that is unknown, revoked or expired.
    pub(crate) async fn admit(&self, secret: &str) -> Result<Option<Credential>> {
        let id = identify(secret);
        // The comparison takes the same time wherever two proofs differ.
        let proven = |proof: &[u8]| hmac::verify(&self.signer, secret.as_bytes(), proof).is_ok();
        if let Some((principal, proof)) = &self.operator
            && *principal == id
            && proven(proof)
        {
            let access = Arc::new(Access::everything());
            return Ok(Some(Credential {
                principal: id,
                project: None,
                access,
                objects: None,
                visitor: false,
            }));
        }
        let tokens = self.tokens.read().await?;
        let Some(record) = tokens.get(&id) else { return Ok(None) };
        let known = unhex(&record.proof).is_some_and(|proof| proven(&proof));
        if !known || record.token.access.expired(now_s()) {
            return Ok(None);
        }
        Ok(Some(Credential {
            principal: id,
            project: Some(record.project.clone()),
            access: Arc::new(record.token.access.clone()),
            objects: record.objects.clone(),
            visitor: false,
        }))
    }

    /// Who presents a secret and what they may do in this project, for other protocols that this process serves.
    /// Nothing for a token that is unknown, revoked, expired, of another project or for objects only.
    pub async fn access(&self, project: &StoreId, secret: &str) -> Result<Option<(String, Arc<Access>)>> {
        let known = self.admit(secret).await?;
        let known = known.filter(|known| known.objects.is_none() && known.covers(Some(project)));
        Ok(known.map(|known| (known.principal, known.access)))
    }

    /// What a principal may do in this project now, or nothing without a valid token.
    pub(crate) async fn current(&self, project: &StoreId, principal: &str) -> Result<Option<Access>> {
        if self.operator.as_ref().is_some_and(|(operator, _)| operator == principal) {
            return Ok(Some(Access::everything()));
        }
        let (tokens, now) = (self.tokens.read().await?, now_s());
        let valid = |record: &&Record| record.project == *project && !record.token.access.expired(now);
        Ok(tokens.get(principal).filter(valid).map(|record| record.token.access.clone()))
    }

    /// Tokens of a project, without those that only reach objects or have expired.
    pub async fn list(&self, project: &StoreId) -> Result<Vec<Token>> {
        let (tokens, now) = (self.tokens.read().await?, now_s());
        let shown = tokens.values().filter(|record| {
            record.project == *project && record.objects.is_none() && !record.token.access.expired(now)
        });
        Ok(shown.map(|record| record.token.clone()).collect())
    }

    /// Returns the secret too, which is never shown again.
    pub async fn create(&self, project: &StoreId, name: &str, access: Access) -> Result<(Token, String)> {
        self.create_once(project, name, access, None).await
    }

    /// The secret of an earlier answer is stored nowhere. A repeated request gets a new one in its place.
    pub(crate) async fn create_once(
        &self,
        project: &StoreId,
        name: &str,
        access: Access,
        once: Option<&tl_run::Once>,
    ) -> Result<(Token, String)> {
        let secret = new_secret()?;
        let once = once.map(|once| Once { id: once.id.clone(), request: once.request.clone() });
        let record = Record { once, ..self.record(project, name, access, &secret)? };
        Ok((self.store(record).await?, secret))
    }

    /// Let a worker reach the objects below `scope` until `expires_at_s`, and nothing else.
    pub async fn grant(
        &self,
        project: &StoreId,
        name: &str,
        scope: ObjectScope,
        expires_at_s: u64,
    ) -> Result<(Token, String)> {
        crate::proxy::check_key(&scope.prefix)?;
        let (secret, access) =
            (new_secret()?, Access { expires_at_s: Some(expires_at_s), ..Access::default() });
        let record = Record { objects: Some(scope), ..self.record(project, name, access, &secret)? };
        Ok((self.store(record).await?, secret))
    }

    /// Withdraw a token by its ID, or all with this name.
    pub async fn revoke(&self, project: &StoreId, token: &str) -> Result<()> {
        let remove = |tokens: &mut Map<String, Record>| {
            let before = tokens.len();
            let named = |record: &Record| record.token.id == token || record.token.name == token;
            tokens.retain(|_, record| record.project != *project || !named(record));
            if tokens.len() == before {
                return Err(Error::NotFound(format!("no token {token}")));
            }
            Ok(())
        };
        self.tokens.update(remove).await
    }

    /// Give an app a token until `expires_at_s`. An app takes its token along when it connects to another
    /// replica, and from then on the earlier connection has no say in it.
    pub(crate) async fn lease(
        &self,
        project: &StoreId,
        name: &str,
        access: &Access,
        secret: Option<&str>,
        expires_at_s: u64,
    ) -> Result<Lease> {
        let secret = secret.map_or_else(new_secret, |secret| Ok(secret.to_owned()))?;
        if !well_formed(&secret) {
            return Err(invalid("this is not the token of an app"));
        }
        let generation = hex(&random::<16>()?);
        let leased = Access { expires_at_s: Some(until(access, expires_at_s)), ..access.clone() };
        let lease = Some(generation.clone());
        let record = Record { lease, ..self.record(project, name, leased, &secret)? };
        let id = self.store(record).await?.id;
        Ok(Lease { secret, id, generation })
    }

    /// Let a lease last longer. Fails for good once somebody revoked it or another connection took over.
    pub(crate) async fn renew(&self, lease: &Lease, access: &Access, expires_at_s: u64) -> Result<()> {
        let extend = |tokens: &mut Map<String, Record>| {
            let ended = || Error::PermissionDenied("the token of this app was revoked or moved on".into());
            let held = |record: &&mut Record| record.lease.as_ref() == Some(&lease.generation);
            let record = tokens.get_mut(&lease.id).filter(held).ok_or_else(ended)?;
            record.token.access.expires_at_s = Some(until(access, expires_at_s));
            Ok(())
        };
        self.tokens.update(extend).await
    }

    /// Withdraw a lease, unless another connection has it by now. One that is gone changes nothing in the store, which
    /// may be gone as well.
    pub(crate) async fn release(&self, lease: &Lease) -> Result<()> {
        let remove = |tokens: &mut Map<String, Record>| {
            let held = tokens.get(&lease.id).is_some_and(|it| it.lease.as_ref() == Some(&lease.generation));
            if !held {
                return Err(Error::NotFound("this lease is over".into()));
            }
            tokens.remove(&lease.id);
            Ok(())
        };
        match self.tokens.update(remove).await {
            Err(Error::NotFound(_)) => Ok(()),
            done => done,
        }
    }

    fn record(&self, project: &StoreId, name: &str, access: Access, secret: &str) -> Result<Record> {
        if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
            return Err(invalid("a token needs a name of up to 256 printable bytes"));
        }
        access.check()?;
        let token = Token { id: identify(secret), name: name.to_owned(), access, created_at_s: now_s() };
        let proof = hex(hmac::sign(&self.signer, secret.as_bytes()).as_ref());
        Ok(Record { token, project: project.clone(), proof, objects: None, lease: None, once: None })
    }

    async fn store(&self, record: Record) -> Result<Token> {
        let insert = |tokens: &mut Map<String, Record>| {
            let now = now_s();
            if tokens.get(&record.token.id).is_some_and(|known| !same_holder(known, &record)) {
                return Err(Error::PermissionDenied("this token allows something else".into()));
            }
            if let Some(once) = &record.once {
                let same = |known: &Record| known.once.as_ref().is_some_and(|known| known.id == once.id);
                let other = |known: &Once| known.request != once.request;
                if tokens.values().filter(|known| same(known)).flat_map(|known| &known.once).any(other) {
                    return Err(invalid("this idempotency key belongs to another request"));
                }
                tokens.retain(|_, known| !same(known));
            }
            tokens.retain(|_, record| !record.token.access.expired(now));
            tokens.insert(record.token.id.clone(), record.clone());
            Ok(())
        };
        self.tokens.update(insert).await?;
        Ok(record.token)
    }
}

/// When a lease ends, which is never later than its access.
fn until(access: &Access, expires_at_s: u64) -> u64 {
    access.expires_at_s.map_or(expires_at_s, |own| own.min(expires_at_s))
}

/// Whether two records differ in nothing but how long they last.
fn same_holder(known: &Record, new: &Record) -> bool {
    let lasting = |record: &Record| Access { expires_at_s: None, ..record.token.access.clone() };
    (&known.project, &known.token.name, &known.objects) == (&new.project, &new.token.name, &new.objects)
        && lasting(known) == lasting(new)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use bytes::Bytes;

    use super::*;
    use crate::control::Stored;

    #[derive(Default)]
    struct One(Mutex<(u64, Option<Bytes>)>);

    #[async_trait]
    impl ControlStore for One {
        async fn read(&self, _: &str, known: Option<&str>) -> Result<Option<Stored>> {
            let (count, body) = self.0.lock().unwrap().clone();
            let version = body.is_some().then(|| count.to_string());
            Ok((known.is_none() || known != version.as_deref()).then_some(Stored { body, version }))
        }

        async fn swap(&self, _: &str, version: Option<&str>, body: Bytes) -> Result<bool> {
            let mut held = self.0.lock().unwrap();
            let same = held.1.is_some().then(|| held.0.to_string()).as_deref() == version;
            if same {
                *held = (held.0 + 1, Some(body));
            }
            Ok(same)
        }
    }

    fn denied<T: std::fmt::Debug>(result: Result<T>) {
        assert!(matches!(result, Err(Error::PermissionDenied(_))), "{result:?}");
    }

    #[tokio::test]
    async fn only_its_own_connection_renews_and_withdraws_a_lease() {
        let store = Arc::new(One::default());
        let replica = || Registry::new(store.clone(), &Kek::new(&[7; 32]), None).unwrap();
        let (a, b, project) = (replica(), replica(), StoreId("s".into()));
        let (access, later) = (Access::preset("viewer").unwrap(), now_s() + 90);
        let known = async |registry: &Registry, secret: &str| registry.admit(secret).await.unwrap().is_some();

        let first = a.lease(&project, "app:x", &access, None, later).await.unwrap();
        a.renew(&first, &access, later + 1).await.unwrap();
        // The app connects to another replica, and then the first one notices that it is gone.
        let second = b.lease(&project, "app:x", &access, Some(&first.secret), later).await.unwrap();
        a.release(&first).await.unwrap();
        denied(a.renew(&first, &access, later).await);
        assert!(known(&b, &second.secret).await && known(&replica(), &second.secret).await);
        b.renew(&second, &access, later).await.unwrap();

        // A renewal that is under way when somebody revokes the token does not bring it back.
        let (revoked, _either) = tokio::join!(a.revoke(&project, "app:x"), b.renew(&second, &access, later));
        revoked.unwrap();
        denied(b.renew(&second, &access, later).await);
        assert!(!known(&replica(), &second.secret).await);
        b.release(&second).await.unwrap();

        // Whoever leaves late does not bring the document of a removed store back.
        let third = a.lease(&project, "app:x", &access, None, later).await.unwrap();
        let empty = (0, None);
        *store.0.lock().unwrap() = empty.clone();
        a.release(&third).await.unwrap();
        denied(a.renew(&third, &access, later).await);
        assert_eq!(*store.0.lock().unwrap(), empty);
    }
}
