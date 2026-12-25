//! A separate operator-provisioned KEK protects the per-store data key.
//! Listing never opens individual ciphertexts.
use super::identity::Control;
use aws_lc_rs::{aead::LessSafeKey, hkdf};
use std::{
    env,
    fs::{self, File},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
};
use tl_core::{Error, Map, Result, Set, invalid, runtime};

fn denied() -> Error {
    Error::PermissionDenied(
        "cannot unlock secrets, check TL_KEK_FILE or TL_KEK_KEYRING and encrypted state".into(),
    )
}

pub(crate) use tl_net::{
    envelope_key as key, open_envelope as open, random_bytes as random, seal_envelope as seal,
};

fn directory() -> Result<PathBuf> {
    Ok(PathBuf::from(env::var_os("HOME").ok_or_else(denied)?).join(".config/tl"))
}

fn local_dir() -> Result<PathBuf> {
    let dir = directory()?;
    fs::DirBuilder::new().mode(0o700).recursive(true).create(&dir).map_err(runtime)?;
    Ok(dir)
}

pub fn lookup(names: &Set<&str>) -> Result<Arc<Map<String, tl_job::SecretGrant>>> {
    if names.is_empty() {
        return Ok(Arc::default());
    }
    resolve(&local_dir()?, "local", names, None)
}

pub(crate) fn resolve(
    dir: &Path,
    scope: &str,
    names: &Set<&str>,
    control: Option<&Control>,
) -> Result<Arc<Map<String, tl_job::SecretGrant>>> {
    let Vault { dek, grants, mut map, .. } = unlock(dir, scope, control)?;
    let mut values = Map::new();
    for &name in names {
        let bytes = map.get_mut(name).ok_or_else(|| invalid("missing declared secret"))?;
        // Each set replaces the ciphertext, including when the same literal
        // is supplied again. Old actor state cannot reinstall a rotated value.
        let version = tl_core::digest("actor-secret-v1", [name.as_bytes(), bytes.as_slice()]);
        let mut checkpoint = [0; 32];
        grants
            .expand(&[version.as_bytes()], hkdf::HKDF_SHA256)
            .and_then(|okm| okm.fill(&mut checkpoint))
            .map_err(|_| denied())?;
        let value = String::from_utf8(open(&dek, name, bytes)?.to_vec()).map_err(|_| denied())?;
        values.insert(name.to_owned(), tl_job::SecretGrant { value, checkpoint: Some(checkpoint) });
    }
    Ok(Arc::new(values))
}

struct Vault {
    lock: File,
    wrapped: Vec<u8>,
    dek: LessSafeKey,
    grants: hkdf::Prk,
    map: Map<String, Vec<u8>>,
}

fn keyring_key(profile: &str) -> Result<LessSafeKey> {
    use std::{
        io::Read,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    if profile.is_empty()
        || profile.len() > 128
        || !profile.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(invalid("invalid Secret Service profile"));
    }
    // The operator provisions a 32-byte key as 64 hex digits. Only the
    // non-secret lookup attributes are arguments. Disable prompts and logs.
    let mut command = Command::new("/usr/bin/secret-tool");
    command.env_clear();
    for var in ["DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR", "HOME"] {
        if let Some(value) = env::var_os(var) {
            command.env(var, value);
        }
    }
    let mut child = command
        .args(["lookup", "service", "tensorlane", "profile", profile])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|_| denied())?;
    let deadline = Instant::now() + Duration::from_millis(750);
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(denied());
            }
        }
    }
    let mut text = Vec::new();
    child.stdout.take().ok_or_else(denied)?.take(66).read_to_end(&mut text).map_err(|_| denied())?;
    let hex = text.strip_suffix(b"\n").unwrap_or(&text);
    if hex.len() != 64 || !hex.iter().all(u8::is_ascii_hexdigit) {
        return Err(denied());
    }
    let mut raw = [0; 32];
    for (byte, pair) in raw.iter_mut().zip(hex.as_chunks::<2>().0) {
        *byte =
            u8::from_str_radix(std::str::from_utf8(pair).map_err(|_| denied())?, 16).map_err(|_| denied())?;
    }
    text.fill(0);
    let result = key(&raw);
    raw.fill(0);
    result
}

pub(crate) fn wrapping_key() -> Result<LessSafeKey> {
    if let Some(profile) = env::var_os("TL_KEK_KEYRING") {
        if env::var_os("TL_KEK_FILE").is_some() {
            return Err(invalid("select one key encryption key provider"));
        }
        return keyring_key(profile.to_str().ok_or_else(denied)?);
    }
    let path = PathBuf::from(env::var_os("TL_KEK_FILE").ok_or_else(denied)?);
    tl_net::load_envelope_key(&path).map_err(|_| denied())
}

pub(crate) fn read(dir: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(dir.join("secrets.enc")) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(runtime(e)),
    }
}

fn unlock(dir: &Path, scope: &str, control: Option<&Control>) -> Result<Vault> {
    let kek = wrapping_key()?;
    let root = fs::symlink_metadata(dir).map_err(runtime)?;
    if !root.is_dir() || root.uid() != rustix::process::geteuid().as_raw() || root.mode() & 0o022 != 0 {
        return Err(denied());
    }
    let lock = File::open(dir).map_err(runtime)?;
    lock.try_lock().map_err(|_| runtime("secret store busy"))?;
    let bytes = match control {
        Some(db) => db.secrets()?,
        None => read(dir)?,
    };
    let (wrapped, map): (Vec<u8>, Map<String, Vec<u8>>) = match bytes {
        Some(bytes) => serde_json::from_slice(&bytes).map_err(|_| denied())?,
        None => (seal(&kek, scope, random::<32>()?.to_vec())?, Map::new()),
    };
    let mut raw = wrapped.clone();
    let dek = key(open(&kek, scope, &mut raw)?)?;
    let grants = hkdf::Salt::new(hkdf::HKDF_SHA256, b"tl-actor-grant-v1").extract(&raw[..32]);
    raw.fill(0);
    Ok(Vault { lock, wrapped, dek, grants, map })
}

pub fn local(action: &str, name: &str, value: Option<&str>) -> Result<Vec<String>> {
    manage(&local_dir()?, "local", action, name, value, None)
}

pub(crate) fn manage(
    dir: &Path,
    scope: &str,
    action: &str,
    name: &str,
    value: Option<&str>,
    control: Option<&Control>,
) -> Result<Vec<String>> {
    let Vault { lock, wrapped, dek, mut map, .. } = unlock(dir, scope, control)?;
    if action == "ls" {
        return Ok(map.into_keys().collect());
    }
    if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
        return Err(invalid("invalid secret name"));
    }
    match (action, value) {
        ("set", Some(text)) if text.len() <= 16384 && (map.len() < 1024 || map.contains_key(name)) => {
            map.insert(name.into(), seal(&dek, name, text.as_bytes().to_vec())?);
        }
        ("rm", None) => {
            map.remove(name).ok_or_else(|| invalid("secret not found"))?;
        }
        _ => return Err(invalid("invalid secret operation or size limit exceeded")),
    }
    if let Some(db) = control {
        db.replace_secrets(&serde_json::to_vec(&(wrapped, map)).map_err(|_| denied())?)?;
        return Ok(Vec::new());
    }
    let bytes = serde_json::to_vec(&(wrapped, map)).map_err(|_| denied())?;
    super::identity::replace(dir, Path::new("secrets.enc"), &bytes)?;
    // Release the vault lock only after the directory sync.
    drop(lock);
    Ok(Vec::new())
}

/// Doctor may validate configured ciphertexts, never list or return their contents.
pub fn check() -> Result<()> {
    validate(&directory()?, "local", None)
}

pub(crate) fn validate(dir: &Path, scope: &str, control: Option<&Control>) -> Result<()> {
    if match control {
        Some(db) => db.secrets()?.is_none(),
        None => !dir.join("secrets.enc").try_exists().map_err(|_| denied())?,
    } {
        if env::var_os("TL_KEK_KEYRING").is_some() || env::var_os("TL_KEK_FILE").is_some() {
            wrapping_key()?;
        }
        return Ok(());
    }
    let Vault { dek, mut map, .. } = unlock(dir, scope, control)?;
    for (name, bytes) in &mut map {
        std::str::from_utf8(open(&dek, name, bytes)?).map_err(|_| denied())?;
    }
    Ok(())
}

/// The local launcher may resolve only the frozen constructor on this activation.
pub fn actor<S>(
    activation: &tl_store::ActorActivation<S, tl_job::JobAssignment>,
) -> Result<Arc<Map<String, tl_job::SecretGrant>>> {
    let tl_job::JobTask::StartActor { spec, .. } = &activation.assignment().task else {
        return Err(denied());
    };
    lookup(&spec.call.secret_names())
}
