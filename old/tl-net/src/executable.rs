//! Which executable file a local peer runs, for the owner handshake.
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    os::unix::fs::MetadataExt,
    path::Path,
    sync::OnceLock,
};
use tl_core::{Result, runtime};

/// Equal only for the same file: a rebuild has a new inode, size or mtime.
/// One `stat`, never a read.
pub fn executable_id(path: &Path) -> Result<String> {
    let meta = std::fs::metadata(path)
        .map_err(|e| runtime(format!("cannot identify the tl executable {}: {e}", path.display())))?;
    let mut hasher = DefaultHasher::new();
    (meta.dev(), meta.ino(), meta.size(), meta.mtime(), meta.mtime_nsec()).hash(&mut hasher);
    Ok(format!("{:016x}", hasher.finish()))
}

/// This process's executable. On Linux `/proc/self/exe` resolves to the
/// running image even after the file on disk was replaced by a rebuild.
pub fn current_executable_id() -> Result<&'static str> {
    static CURRENT: OnceLock<std::result::Result<String, String>> = OnceLock::new();
    let id = CURRENT.get_or_init(|| {
        let exe = if cfg!(target_os = "linux") {
            Ok(std::path::PathBuf::from("/proc/self/exe"))
        } else {
            std::env::current_exe().map_err(runtime)
        };
        exe.and_then(|exe| executable_id(&exe)).map_err(|e| e.to_string())
    });
    id.as_deref().map_err(|e| runtime(e.clone()))
}
