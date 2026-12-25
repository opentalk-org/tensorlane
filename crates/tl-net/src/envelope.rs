//! Authenticated envelopes for credentials and control records. Callers
//! supply the operation-specific key and associated data independently.
use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use tl_core::{Error, Result, runtime};

fn denied() -> Error {
    Error::PermissionDenied("invalid protected data or key".into())
}

pub fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(runtime)?;
    Ok(bytes)
}

pub fn key(bytes: &[u8]) -> Result<LessSafeKey> {
    Ok(LessSafeKey::new(UnboundKey::new(&AES_256_GCM, bytes).map_err(|_| denied())?))
}

pub fn seal(key: &LessSafeKey, context: &str, mut bytes: Vec<u8>) -> Result<Vec<u8>> {
    let nonce = random()?;
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(nonce),
        Aad::from(context.as_bytes()),
        &mut bytes,
    )
    .map_err(|_| denied())?;
    bytes.extend(nonce);
    Ok(bytes)
}

pub fn open<'a>(key: &LessSafeKey, context: &str, bytes: &'a mut [u8]) -> Result<&'a [u8]> {
    let (data, nonce) = bytes.split_at_mut(bytes.len().checked_sub(12).ok_or_else(denied)?);
    let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| denied())?;
    Ok(key.open_in_place(nonce, Aad::from(context.as_bytes()), data).map_err(|_| denied())?)
}

#[cfg(target_os = "linux")]
pub fn private_file(path: &std::path::Path) -> Result<std::fs::File> {
    use std::{
        fs::File,
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };
    let uid = rustix::process::geteuid().as_raw();
    let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
    let file =
        File::options().read(true).custom_flags(flags.bits() as i32).open(path).map_err(|_| denied())?;
    let meta = file.metadata().map_err(|_| denied())?;
    if !meta.is_file() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
        return Err(denied());
    }
    Ok(file)
}

#[cfg(target_os = "linux")]
pub fn load(path: &std::path::Path) -> Result<LessSafeKey> {
    use std::io::Read;
    let mut file = private_file(path)?;
    if !path.is_absolute() || file.metadata().map_err(|_| denied())?.len() != 32 {
        return Err(denied());
    }
    let mut bytes = [0; 32];
    file.read_exact(&mut bytes).map_err(|_| denied())?;
    let result = key(&bytes);
    bytes.fill(0);
    result
}
