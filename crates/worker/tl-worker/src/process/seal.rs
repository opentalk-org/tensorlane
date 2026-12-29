//! Encrypts the states of actors that read secrets, because a state may quote them. Only a worker that is
//! granted the same secrets can open one, and only for the same actor.
use ring::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf::{HKDF_SHA256, KeyType, Salt};
use ring::rand::{SecureRandom, SystemRandom};
use tl_core::{Error, Map, Result, Set, invalid};

use super::journal::JOURNAL;
use super::secret::Secret;

/// Starts every envelope. A plain state is a JSON object and never starts like this.
const VERSION: &[u8] = b"tl-actor-v1:";

fn rejected() -> Error {
    invalid("actor checkpoint cannot be authenticated with the current secret grant")
}

/// The key of one actor, bound to the checkpoint keys of all secrets that it reads.
pub(super) struct Cipher {
    key: LessSafeKey,
    random: SystemRandom,
}

struct KeyLen;

impl KeyType for KeyLen {
    fn len(&self) -> usize {
        CHACHA20_POLY1305.key_len()
    }
}

impl Cipher {
    /// `None` without secrets. A secret without a checkpoint key is an error: its actor could not be stored.
    pub fn new(context: &str, names: &Set<&str>, secrets: &Map<String, Secret>) -> Result<Option<Self>> {
        if names.is_empty() {
            return Ok(None);
        }
        let mut material = Vec::with_capacity(32 * names.len());
        for name in names {
            let key = secrets.get(*name).and_then(Secret::checkpoint_key);
            let key = key.ok_or_else(|| {
                invalid(format!("the secret {name} has no checkpoint key to protect the state of its actor"))
            })?;
            material.extend_from_slice(key);
        }
        let root = Salt::new(HKDF_SHA256, VERSION).extract(&material);
        material.fill(0);
        let mut raw = [0; 32];
        let info = [context.as_bytes()];
        let expanded = root.expand(&info, KeyLen).and_then(|key| key.fill(&mut raw));
        let key = expanded.and_then(|()| UnboundKey::new(&CHACHA20_POLY1305, &raw));
        raw.fill(0);
        let key = LessSafeKey::new(key.map_err(|_| rejected())?);
        Ok(Some(Self { key, random: SystemRandom::new() }))
    }

    /// Append the envelope of `data`, which holds no line break. `context` has to be the same to open it.
    pub fn seal(&self, context: &str, data: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let mut nonce = [0; NONCE_LEN];
        self.random.fill(&mut nonce).map_err(|_| rejected())?;
        let mut body = data.to_vec();
        let unique = Nonce::assume_unique_for_key(nonce);
        self.key
            .seal_in_place_append_tag(unique, Aad::from(context.as_bytes()), &mut body)
            .map_err(|_| rejected())?;
        out.extend_from_slice(VERSION);
        // A line break separates the states of a journal.
        for byte in nonce.into_iter().chain(body) {
            match byte {
                b'=' => out.extend_from_slice(b"=e"),
                b'\n' => out.extend_from_slice(b"=n"),
                byte => out.push(byte),
            }
        }
        Ok(())
    }

    pub fn open(&self, context: &str, envelope: &[u8]) -> Result<Vec<u8>> {
        let mut bytes = envelope.strip_prefix(VERSION).ok_or_else(rejected)?.iter();
        let mut data = Vec::with_capacity(envelope.len());
        while let Some(byte) = bytes.next() {
            data.push(match (byte, *byte == b'=') {
                (byte, false) => *byte,
                _ => match bytes.next() {
                    Some(b'e') => b'=',
                    Some(b'n') => b'\n',
                    _ => return Err(rejected()),
                },
            });
        }
        let (nonce, body) = data.split_first_chunk_mut::<NONCE_LEN>().ok_or_else(rejected)?;
        let nonce = Nonce::assume_unique_for_key(*nonce);
        let plain = self.key.open_in_place(nonce, Aad::from(context.as_bytes()), body);
        Ok(plain.map_err(|_| rejected())?.to_vec())
    }

    /// Encrypt every state of a journal. Its first one is `previous` again, byte for byte, because the store
    /// compares the end of one journal with the start of the next.
    pub fn seal_journal(&self, context: &str, journal: &[u8], previous: Option<&[u8]>) -> Result<Vec<u8>> {
        let mut sealed = Vec::with_capacity(journal.len());
        for (index, state) in journal.split(|byte| *byte == b'\n').enumerate() {
            match previous.filter(|_| index == 0) {
                Some(previous) if self.open(context, previous)? == state => {
                    sealed.extend_from_slice(previous)
                }
                Some(_) => return Err(rejected()),
                None => {
                    if index > 0 {
                        sealed.push(b'\n');
                    }
                    // A row inside a vector has no state.
                    if !state.is_empty() {
                        self.seal(context, state, &mut sealed)?;
                    }
                }
            }
            if sealed.len() > JOURNAL {
                return Err(invalid("the encrypted states of an actor exceed 64 MiB in one unit"));
            }
        }
        Ok(sealed)
    }
}

/// Open `state` where there is a key. Without one, a state that needs a key is an error.
pub(super) fn open(cipher: Option<&Cipher>, context: &str, state: &[u8]) -> Result<Vec<u8>> {
    match cipher {
        Some(cipher) => cipher.open(context, state),
        None if state.starts_with(VERSION) => Err(rejected()),
        None => Ok(state.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cipher(actor: &str, key: Option<u8>) -> Result<Option<Cipher>> {
        let secret = Secret::new("hunter2");
        let secret = key.map_or(secret.clone(), |byte| secret.with_checkpoint_key([byte; 32]));
        Cipher::new(actor, &Set::from(["key"]), &Map::from([("key".to_owned(), secret)]))
    }

    #[test]
    fn journals_are_bound_to_the_actor_and_its_secrets() {
        let one = cipher("one", Some(1)).unwrap().unwrap();
        let journal = b"{\"token\":\"hunter2\"}\n\n{\"n\":2}";
        let sealed = one.seal_journal("one", journal, None).unwrap();
        assert!(!sealed.windows(7).any(|part| part == b"hunter2"));
        let lines: Vec<_> = sealed.split(|byte| *byte == b'\n').collect();
        assert_eq!((lines.len(), lines[1]), (3, &b""[..]));

        let last = lines[2];
        assert_eq!(cipher("one", Some(1)).unwrap().unwrap().open("one", last).unwrap(), b"{\"n\":2}");
        assert!(cipher("one", Some(2)).unwrap().unwrap().open("one", last).is_err(), "another key");
        assert!(cipher("two", Some(1)).unwrap().unwrap().open("one", last).is_err(), "another actor");
        assert!(one.open("two", last).is_err());
        assert!(one.open("one", &last[..last.len() - 3]).is_err());
        assert!(open(None, "one", last).is_err(), "no key at all");
        assert!(one.open("one", b"{\"n\":2}").is_err(), "a plain state");

        let next = one.seal_journal("one", b"{\"n\":2}\n{\"n\":3}", Some(last)).unwrap();
        assert_eq!(next.split(|byte| *byte == b'\n').next().unwrap(), last);
        assert!(one.seal_journal("one", b"{\"n\":9}\n{}", Some(last)).is_err());
    }

    #[test]
    fn a_secret_without_a_checkpoint_key_is_refused() {
        let error = cipher("one", None).err().unwrap();
        assert!(error.to_string().contains("no checkpoint key"), "{error}");
        assert!(Cipher::new("one", &Set::new(), &Map::new()).unwrap().is_none());
    }
}
