//! Each launch binds authorized values for its own task only.
//! The lease stays serializable without credentials. Only the private worker
//! socket carries resolved arguments, and confidential diagnostics are suppressed.
use std::sync::Arc;
use tl_core::{Map, Result, invalid, runtime};
use tl_graph::{Arg, OpKind, OpNode};

tokio::task_local! { static VALUES: Arc<Map<String,tl_job::SecretGrant>>; }

pub fn with_secrets<F: Future>(
    values: Arc<Map<String, tl_job::SecretGrant>>,
    task: F,
) -> impl Future<Output = F::Output> {
    VALUES.scope(values, task)
}

/// Replace every secret value granted to this task with `[secret]`, raw or in
/// the JSON-escaped form a worker receives it in. Only exact values are
/// caught: a transformed value (sliced, encoded) is not, which is why logs of
/// secret-bearing operations can be turned off (`TL_WORKER_LOGS=nosecrets`).
pub(super) fn redact(text: &str) -> String {
    let mut out = text.to_owned();
    let _ = VALUES.try_with(|values| {
        for grant in values.values().filter(|g| !g.value.is_empty()) {
            let escaped = serde_json::to_string(&grant.value).unwrap_or_default();
            let inner = escaped.get(1..escaped.len().saturating_sub(1)).unwrap_or_default();
            for form in [grant.value.as_str(), inner] {
                if !form.is_empty() {
                    out = out.replace(form, "[secret]");
                }
            }
        }
    });
    out
}

fn bind(arg: &mut Arg) -> Result<()> {
    match arg {
        Arg::Secret(name) => {
            let value = VALUES
                .try_with(|values| values.get(name).map(|grant| serde_json::to_string(&grant.value)))
                .ok()
                .flatten()
                .ok_or_else(|| invalid("missing worker secret grant"))?;
            *arg = Arg::Literal(value.map_err(runtime)?);
        }
        Arg::Record(_, items) => items.values_mut().try_for_each(bind)?,
        Arg::List(items) | Arg::Tuple(items) => items.iter_mut().try_for_each(bind)?,
        _ => (),
    }
    Ok(())
}

pub(super) fn inject(op: &OpNode) -> Result<Option<OpKind>> {
    if op.secret_names().is_empty() {
        return Ok(None);
    }
    let mut kind = op.kind.clone();
    let OpKind::Compute { call, .. } = &mut kind else { unreachable!() };
    call.args.values_mut().chain(call.constructor.values_mut()).try_for_each(bind)?;
    Ok(Some(kind))
}

use aws_lc_rs::{aead::LessSafeKey, hkdf, hmac};
use tl_graph::ActorId;
use tl_net::{envelope_key, open_envelope, seal_envelope};

const VERSION: &[u8] = b"tl-actor-v1:";
fn rejected() -> tl_core::Error {
    invalid("actor checkpoint cannot be authenticated with the current secret grant")
}

struct Cipher {
    key: LessSafeKey,
    previous: Option<Vec<u8>>,
}

impl Cipher {
    fn derive(names: &tl_core::Set<&str>) -> Result<hkdf::Prk> {
        let mut material = Vec::new();
        VALUES
            .try_with(|values| {
                for &name in names {
                    let key = values.get(name).and_then(|g| g.checkpoint).ok_or_else(rejected)?;
                    material.extend_from_slice(&key);
                }
                Ok::<_, tl_core::Error>(())
            })
            .map_err(|_| rejected())??;
        let key = hkdf::Salt::new(hkdf::HKDF_SHA256, VERSION).extract(&material);
        material.fill(0);
        Ok(key)
    }

    fn new(actor: &str, key: &hkdf::Prk) -> Result<Self> {
        let mut raw = [0; 32];
        key.expand(&[actor.as_bytes()], hkdf::HKDF_SHA256)
            .and_then(|okm| okm.fill(&mut raw))
            .map_err(|_| rejected())?;
        let key = envelope_key(&raw)?;
        raw.fill(0);
        Ok(Self { key, previous: None })
    }

    fn decrypt(&self, actor: &str, frame: &[u8]) -> Result<Vec<u8>> {
        let mut data = Vec::with_capacity(frame.len());
        let mut bytes = frame.strip_prefix(VERSION).ok_or_else(rejected)?.iter().copied();
        while let Some(b) = bytes.next() {
            data.push(if b == b'=' {
                match bytes.next() {
                    Some(b'e') => b'=',
                    Some(b'n') => b'\n',
                    _ => return Err(rejected()),
                }
            } else {
                b
            });
        }
        let size = open_envelope(&self.key, actor, &mut data).map_err(|_| rejected())?.len();
        data.truncate(size);
        Ok(data)
    }

    fn encrypt(&self, actor: &str, state: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let bytes = seal_envelope(&self.key, actor, state.to_vec())?;
        // Actor journals use newline as the record boundary. Escape exactly
        // that separator and the escape byte, preserving the binary payload.
        out.extend_from_slice(VERSION);
        for b in bytes {
            match b {
                b'=' => out.extend_from_slice(b"=e"),
                b'\n' => out.extend_from_slice(b"=n"),
                b => out.push(b),
            }
        }
        Ok(())
    }

    fn seal(&mut self, actor: &str, journal: &mut Vec<u8>) -> Result<()> {
        if journal.is_empty() {
            return Ok(());
        }
        let mut encrypted = Vec::new();
        let mut last = 0;
        for (i, state) in journal.split(|b| *b == b'\n').enumerate() {
            if i == 0
                && let Some(frame) = &self.previous
            {
                // The store verifies continuity by byte identity, so preserve
                // the predecessor ciphertext after checking its plaintext.
                if self.decrypt(actor, frame)? != state {
                    return Err(rejected());
                }
                encrypted.extend_from_slice(frame);
                continue;
            }
            if i > 0 {
                encrypted.push(b'\n')
            }
            // An unobserved row inside a physical vector carries no state.
            if i > 0 && state.is_empty() {
                continue;
            }
            last = encrypted.len();
            self.encrypt(actor, state, &mut encrypted)?;
            if encrypted.len() > 64 << 20 {
                return Err(invalid("encrypted actor journal exceeds capacity"));
            }
        }
        self.previous = Some(encrypted[last..].to_vec());
        *journal = encrypted;
        Ok(())
    }
}

/// Interactive calls persist replies as well as actor state. Both cross
/// the journal boundary only after sealing under distinct associated data.
pub(super) struct Service(Option<(Cipher, hmac::Key)>);
impl Service {
    pub fn bind(actor: &str, call: &mut tl_graph::CallSpec) -> Result<Self> {
        let names = call.secret_names();
        if names.is_empty() {
            return Ok(Self(None));
        }
        let root = Cipher::derive(&names)?;
        let key = Cipher::new(&format!("service/{actor}"), &root)?;
        let mut raw = [0; 32];
        root.expand(&[b"service-request/", actor.as_bytes()], hkdf::HKDF_SHA256)
            .and_then(|okm| okm.fill(&mut raw))
            .map_err(|_| rejected())?;
        let requests = hmac::Key::new(hmac::HMAC_SHA256, &raw);
        raw.fill(0);
        call.constructor.values_mut().try_for_each(bind)?;
        Ok(Self(Some((key, requests))))
    }
    pub fn confidential(&self) -> bool {
        self.0.is_some()
    }
    // A caller can pass a prior result back as an argument. Keep only a
    // keyed replay identity, including the sequence number, in this case.
    pub fn request(&self, request: Vec<u8>) -> Vec<u8> {
        match &self.0 {
            Some((_, key)) => hmac::sign(key, &request).as_ref().to_vec(),
            None => request,
        }
    }
    pub fn seal(&self, context: &str, data: Vec<u8>, limit: usize) -> Result<Vec<u8>> {
        let Some((key, _)) = &self.0 else { return Ok(data) };
        let mut frame = Vec::new();
        key.encrypt(context, &data, &mut frame)?;
        if frame.len() > limit {
            return Err(invalid("encrypted actor record exceeds capacity"));
        }
        Ok(frame)
    }
    pub fn open(&self, context: &str, frame: Vec<u8>) -> Result<Vec<u8>> {
        match &self.0 {
            Some((key, _)) => key.decrypt(context, &frame),
            None if frame.starts_with(VERSION) => Err(rejected()),
            None => Ok(frame),
        }
    }
}

#[derive(Default)]
pub(super) struct Checkpoints(Map<ActorId, Cipher>);
impl Checkpoints {
    pub fn new(op: &OpNode) -> Result<Self> {
        let names = op.secret_names();
        if op.actors.is_empty() || names.is_empty() {
            return Ok(Self::default());
        }
        let key = Cipher::derive(&names)?;
        op.actors.iter().map(|id| Ok((id.clone(), Cipher::new(id, &key)?))).collect::<Result<_>>().map(Self)
    }

    pub fn open(&mut self, id: &str, state: Vec<u8>) -> Result<Vec<u8>> {
        if state.is_empty() {
            return Ok(state);
        }
        if let Some(cipher) = self.0.get_mut(id) {
            let decoded = cipher.decrypt(id, &state)?;
            cipher.previous = Some(state);
            Ok(decoded)
        } else if state.starts_with(VERSION) {
            Err(rejected())
        } else {
            Ok(state)
        }
    }

    pub fn seal(&mut self, mut logs: Map<ActorId, Vec<u8>>) -> Result<Map<ActorId, Vec<u8>>> {
        for (id, log) in &mut logs {
            if let Some(cipher) = self.0.get_mut(id) {
                cipher.seal(id, log)?
            }
        }
        Ok(logs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn grant(byte: u8) -> Arc<Map<String, tl_job::SecretGrant>> {
        Arc::new(Map::from([(
            "test".into(),
            tl_job::SecretGrant { value: "confidential".into(), checkpoint: Some([byte; 32]) },
        )]))
    }

    #[tokio::test]
    async fn checkpoints_are_bound_to_actor_and_secret_version() -> Result<()> {
        let names = tl_core::Set::from(["test"]);
        let make =
            |version| with_secrets(grant(version), async { Cipher::new("one", &Cipher::derive(&names)?) });
        let mut cipher = make(1).await?;
        let mut first = b"{\"token\":\"confidential\"}\n{\"counter\":2}".to_vec();
        cipher.seal("one", &mut first)?;
        assert_eq!(first.iter().filter(|&&b| b == b'\n').count(), 1);
        assert!(!first.windows(12).any(|s| s == b"confidential"));
        let previous = first.rsplit(|b| *b == b'\n').next().unwrap();
        assert_eq!(make(1).await?.decrypt("one", previous)?, br#"{"counter":2}"#);
        assert!(make(2).await?.decrypt("one", previous).is_err());
        assert!(cipher.decrypt("other", previous).is_err());
        let mut next = b"{\"counter\":2}\n{\"counter\":3}".to_vec();
        cipher.seal("one", &mut next)?;
        assert_eq!(next.split(|b| *b == b'\n').next().unwrap(), previous);
        assert!(cipher.seal("one", &mut b"{}".to_vec()).is_err());
        Ok(())
    }
}
