//! Encryption at rest. Everything that the server stores or hands out for itself is sealed under one key
//! encryption key (KEK), which only the operator of the server has.
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf::{HKDF_SHA256, Prk, Salt};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use tl_core::{Error, Result, invalid, runtime};

const SALT: usize = 32;

/// Bytes that nobody may find in memory later. They are overwritten when they are dropped.
pub struct Wiped<T: AsMut<[u8]>>(T);

impl<T: AsMut<[u8]>> std::ops::Deref for Wiped<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: AsMut<[u8]>> Drop for Wiped<T> {
    fn drop(&mut self) {
        self.0.as_mut().fill(0);
        // Keeps the compiler from leaving out a write that nothing reads.
        std::hint::black_box(self.0.as_mut());
    }
}

impl<T: AsMut<[u8]>> From<T> for Wiped<T> {
    fn from(bytes: T) -> Self {
        Self(bytes)
    }
}

/// The key encryption key. It never leaves this type.
#[derive(Clone)]
pub struct Kek(Prk);

impl std::fmt::Debug for Kek {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("Kek(..)")
    }
}

/// The same for a wrong key and for changed data: neither may tell the other apart.
fn unreadable() -> Error {
    Error::PermissionDenied("the encrypted state does not open with this server's key".into())
}

impl Kek {
    pub fn new(key: &[u8; 32]) -> Self {
        Self(Salt::new(HKDF_SHA256, b"tl-server-kek-v1").extract(key))
    }

    /// Exactly 64 hexadecimal digits, with nothing around them.
    pub fn from_hex(text: &str) -> Result<Self> {
        let key = unhex(text).map(Wiped::from);
        let key = key.as_deref().and_then(|key| <&[u8; 32]>::try_from(key.as_slice()).ok());
        key.map(Self::new).ok_or_else(|| invalid("a key has exactly 64 hexadecimal digits"))
    }

    /// Bytes for a new key.
    pub fn fresh() -> Result<Wiped<[u8; 32]>> {
        random().map(Wiped::from)
    }

    /// A key for one purpose and one context.
    pub(crate) fn derive(&self, purpose: &str, context: &[u8]) -> Result<Wiped<[u8; 32]>> {
        let mut key = Wiped([0; 32]);
        // The length keeps a purpose from running into its context.
        let length = u64::try_from(purpose.len()).map_err(runtime)?.to_le_bytes();
        self.0
            .expand(&[&length, purpose.as_bytes(), context], HKDF_SHA256)
            .and_then(|okm| okm.fill(&mut key.0))
            .map_err(|_| runtime("cannot derive a key"))?;
        Ok(key)
    }

    pub(crate) fn signer(&self, purpose: &str) -> Result<hmac::Key> {
        Ok(hmac::Key::new(hmac::HMAC_SHA256, &*self.derive(purpose, b"")?))
    }

    /// Every message has its own random salt, and so its own key. That is why the nonce can be constant.
    fn cipher(&self, purpose: &str, salt: &[u8]) -> Result<LessSafeKey> {
        let key = UnboundKey::new(&AES_256_GCM, &*self.derive(purpose, salt)?);
        key.map(LessSafeKey::new).map_err(|_| runtime("cannot make a key"))
    }

    /// `owner` says what the data belongs to. It opens as nothing else.
    pub fn seal(&self, purpose: &str, owner: &str, data: &[u8]) -> Result<Vec<u8>> {
        let mut sealed = random::<SALT>()?.to_vec();
        let cipher = self.cipher(purpose, &sealed)?;
        let mut body = data.to_vec();
        let nonce = Nonce::assume_unique_for_key([0; NONCE_LEN]);
        cipher
            .seal_in_place_append_tag(nonce, Aad::from(owner.as_bytes()), &mut body)
            .map_err(|_| runtime("cannot encrypt"))?;
        sealed.append(&mut body);
        Ok(sealed)
    }

    pub fn open(&self, purpose: &str, owner: &str, sealed: &[u8]) -> Result<Wiped<Vec<u8>>> {
        let (salt, body) = sealed.split_at_checked(SALT).ok_or_else(unreadable)?;
        let (cipher, mut body) = (self.cipher(purpose, salt)?, Wiped(body.to_vec()));
        let nonce = Nonce::assume_unique_for_key([0; NONCE_LEN]);
        let opened = cipher.open_in_place(nonce, Aad::from(owner.as_bytes()), &mut body.0);
        let length = opened.map_err(|_| unreadable())?.len();
        body.0.truncate(length);
        Ok(body)
    }
}

pub(crate) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| runtime("the system has no random numbers"))?;
    Ok(bytes)
}

/// The secret of a token that nobody can guess.
pub fn random_token() -> Result<String> {
    random::<32>().map(|bytes| hex(&bytes))
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |byte: u8| char::from(byte).to_digit(16).and_then(|digit| u8::try_from(digit).ok());
    let (pairs, []) = text.as_bytes().as_chunks::<2>() else { return None };
    pairs.iter().map(|[high, low]| Some((digit(*high)? << 4) | digit(*low)?)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_data_opens_only_with_its_key_purpose_and_owner() {
        let kek = Kek::new(&[7; 32]);
        let sealed = kek.seal("secrets", "demo", b"hunter2").unwrap();
        assert_eq!(**kek.open("secrets", "demo", &sealed).unwrap(), *b"hunter2");
        assert!(!sealed.windows(7).any(|part| part == b"hunter2"));
        assert_ne!(sealed, kek.seal("secrets", "demo", b"hunter2").unwrap());

        for (kek, purpose, owner) in [
            (Kek::new(&[8; 32]), "secrets", "demo"),
            (kek.clone(), "tokens", "demo"),
            (kek.clone(), "secrets", "other"),
        ] {
            assert_eq!(kek.open(purpose, owner, &sealed).err(), Some(unreadable()));
        }
        for at in 0..sealed.len() {
            let mut changed = sealed.clone();
            changed[at] ^= 1;
            assert_eq!(kek.open("secrets", "demo", &changed).err(), Some(unreadable()));
        }
        for length in [0, SALT - 1, SALT, sealed.len() - 1] {
            assert!(kek.open("secrets", "demo", &sealed[..length]).is_err());
        }
        assert_eq!(format!("{kek:?}"), "Kek(..)");
    }

    #[test]
    fn a_key_is_nothing_but_its_digits() {
        let digits = "0f".repeat(32);
        let sealed = Kek::new(&[15; 32]).seal("a", "b", b"c").unwrap();
        assert_eq!(**Kek::from_hex(&digits).unwrap().open("a", "b", &sealed).unwrap(), *b"c");
        let signed = "+1".repeat(32);
        for bad in
            ["", " ", &digits[2..], &format!("{digits} "), &format!("{digits}\n"), &signed, &"é".repeat(32)]
        {
            assert!(Kek::from_hex(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn hexadecimal_text_reads_back() {
        assert_eq!(unhex(&hex(&[0, 171, 255])), Some(vec![0, 171, 255]));
        assert_eq!((unhex("abc"), unhex("zz"), unhex("+1")), (None, None, None));
    }
}
