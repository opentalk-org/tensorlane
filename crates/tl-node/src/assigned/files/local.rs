//! An embedded node alone may open a local dataset. The planner receives a
//! digest. At execution we verify the exact bytes that the decoder will see.
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    path::PathBuf,
    sync::{LazyLock, Mutex},
};
use tl_core::{Digest, Error, Map, Result, invalid, runtime};

const MAX_STAT_ENTRIES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct StatKey {
    canonical_path: PathBuf,
    len: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
    dev: u64,
    ino: u64,
}

#[derive(Default)]
struct StatCache {
    entries: Map<StatKey, (u64, String)>,
    order: BTreeMap<u64, StatKey>,
    clock: u64,
}

impl StatCache {
    fn get(&mut self, key: &StatKey) -> Option<String> {
        let (tick, digest) = self.entries.get_mut(key)?;
        self.order.remove(tick);
        self.clock = self.clock.wrapping_add(1);
        *tick = self.clock;
        self.order.insert(*tick, key.clone());
        Some(digest.clone())
    }

    fn insert(&mut self, key: StatKey, digest: String) {
        self.clock = self.clock.wrapping_add(1);
        let tick = self.clock;
        if let Some((old_tick, _)) = self.entries.insert(key.clone(), (tick, digest)) {
            self.order.remove(&old_tick);
        }
        self.order.insert(tick, key);
        while self.entries.len() > MAX_STAT_ENTRIES {
            if let Some((_, oldest)) = self.order.pop_first() {
                self.entries.remove(&oldest);
            }
        }
    }
}

static STAT_CACHE: LazyLock<Mutex<StatCache>> = LazyLock::new(Default::default);

fn changed() -> Error {
    Error::VersionGone("local external input changed or missing".into())
}

fn stat_stamp(m: &std::fs::Metadata) -> (u64, i64, i64, i64, i64, u64, u64) {
    (m.len(), m.mtime(), m.mtime_nsec(), m.ctime(), m.ctime_nsec(), m.dev(), m.ino())
}

fn open_authorized(uri: &str) -> Result<(File, PathBuf, std::fs::Metadata)> {
    let path = tl_pack::RemoteInput::file_path(uri)?;
    let denied =
        || Error::PermissionDenied("local external input requires TL_INPUT_ROOT authorization".into());
    let root = std::env::var_os("TL_INPUT_ROOT")
        .map(PathBuf::from)
        .filter(|r| r.is_absolute() && r.parent().is_some())
        .ok_or_else(denied)?;
    let relative = path.strip_prefix(&root).map_err(|_| denied())?;
    let canonical_root = std::fs::canonicalize(&root).map_err(|_| denied())?;
    let dir = File::open(&root).map_err(|_| denied())?;
    let input = crate::process::open_beneath(&dir, relative).map_err(|_| changed())?;
    let meta = input.metadata().map_err(|_| changed())?;
    Ok((input, canonical_root.join(relative), meta))
}

fn canonical_version(len: u64, content_digest: &str) -> String {
    let mut digest = Digest::new("local-file-v1");
    digest.add(&len.to_le_bytes());
    digest.add(content_digest.as_bytes());
    digest.finish()
}

fn stream_digest(
    mut input: File,
    before: &std::fs::Metadata,
    canonical_path: PathBuf,
    mut out: impl Write,
    active: impl Fn() -> Result<()>,
) -> Result<String> {
    let before_stamp = stat_stamp(before);
    // Hash content bytes only (never mtime) so touching an identical file
    // preserves the exact canonical version digest. Verify metadata stayed
    // unchanged across the read to catch concurrent edits.
    let mut content = Digest::new("local-file-content-v1");
    let mut buffer = vec![0; 64 << 10];
    let mut remaining = before.len();
    while remaining > 0 {
        active()?;
        let n = remaining.min(buffer.len() as u64) as usize;
        let page = &mut buffer[..n];
        input.read_exact(page).map_err(|_| changed())?;
        content.add(page);
        out.write_all(page).map_err(runtime)?;
        remaining -= n as u64;
    }
    if before_stamp != stat_stamp(&input.metadata().map_err(|_| changed())?) {
        return Err(changed());
    }
    let version = canonical_version(before.len(), &content.finish());
    let key = StatKey {
        canonical_path,
        len: before_stamp.0,
        mtime: before_stamp.1,
        mtime_nsec: before_stamp.2,
        ctime: before_stamp.3,
        ctime_nsec: before_stamp.4,
        dev: before_stamp.5,
        ino: before_stamp.6,
    };
    STAT_CACHE.lock().unwrap_or_else(|e| e.into_inner()).insert(key, version.clone());
    Ok(version)
}

pub(super) fn version(uri: &str) -> Result<String> {
    let (input, canonical_path, before) = open_authorized(uri)?;
    if !before.is_file() {
        return Err(invalid("expected a regular file within the staging allowance"));
    }
    let stamp = stat_stamp(&before);
    let key = StatKey {
        canonical_path: canonical_path.clone(),
        len: stamp.0,
        mtime: stamp.1,
        mtime_nsec: stamp.2,
        ctime: stamp.3,
        ctime_nsec: stamp.4,
        dev: stamp.5,
        ino: stamp.6,
    };
    if let Some(cached) = STAT_CACHE.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        return Ok(cached);
    }
    stream_digest(input, &before, canonical_path, std::io::sink(), || Ok(()))
}

pub(super) fn snapshot(
    uri: &str,
    limit: u64,
    out: impl Write,
    active: impl Fn() -> Result<()>,
) -> Result<String> {
    let (input, canonical_path, before) = open_authorized(uri)?;
    if !before.is_file() || before.len() > limit {
        return Err(invalid("expected a regular file within the staging allowance"));
    }
    stream_digest(input, &before, canonical_path, out, active)
}
