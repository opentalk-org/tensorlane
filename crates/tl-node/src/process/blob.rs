//! Blob requests share an invocation socket with output frames. Only a scoped
//! descriptor can be read, and a path is resolved from the worker's own roots.
use super::{
    stage::{Process, Stage},
    wire::read,
};
use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
use std::{
    fs::File,
    io::Read,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
};
use tl_core::{Result, invalid, runtime};
use tl_pack::WorkerBlobs;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

pub(crate) fn open(dir: &File, path: &Path) -> Result<File> {
    let fd = openat2(
        dir,
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
    )
    .map_err(runtime)?;
    Ok(File::from(fd))
}

enum Payload {
    Small(Vec<u8>),
    Large(File, u64),
}
fn load(root: PathBuf, path: PathBuf, limit: usize, directory: Option<u64>) -> Result<Payload> {
    let mut file = open(&File::open(&root).map_err(runtime)?, &path)?;
    if let Some(disk) = directory {
        file = super::archive::encode(
            file,
            root.parent().ok_or_else(|| invalid("missing scratch parent"))?,
            disk,
        )?;
    }
    let meta = file.metadata().map_err(runtime)?;
    if meta.is_file() && meta.len() > 32 << 20 {
        return Ok(Payload::Large(file, meta.len()));
    }
    if !meta.is_file() || meta.len() > limit as u64 {
        return Err(invalid("invalid or oversized blob file"));
    }
    let mut data = Vec::with_capacity(meta.len() as usize);
    file.take(meta.len() + 1).read_to_end(&mut data).map_err(runtime)?;
    if data.len() as u64 != meta.len() {
        return Err(invalid("blob changed during upload"));
    }
    Ok(Payload::Small(data))
}

pub(super) async fn serve(
    blobs: &mut WorkerBlobs<'_>,
    socket: &mut UnixStream,
    tag: u8,
    limit: usize,
    (stage, process): (&Stage, &Process),
) -> Result<()> {
    if matches!(tag, b'R' | b'M') {
        let mut d = [0; 52];
        socket.read_exact(&mut d).await.map_err(runtime)?;
        if tag == b'M' {
            let mount = process.mount.as_ref().ok_or_else(|| invalid("missing blob mount"))?;
            let path = mount.grant(blobs.mounted_name(&d)?, d)?;
            let name = path.as_os_str().as_bytes();
            socket.write_u32(name.len() as u32).await.map_err(runtime)?;
            return socket.write_all(name).await.map_err(runtime);
        }
        let start = socket.read_u64().await.map_err(runtime)?;
        let end = socket.read_u64().await.map_err(runtime)?;
        if end.saturating_sub(start) > limit.min(16 << 20) as u64 {
            return Err(invalid("oversized blob request"));
        }
        let data = blobs.read(d, start..end).await?;
        socket.write_u32(data.len() as u32).await.map_err(runtime)?;
        return socket.write_all(&data).await.map_err(runtime);
    }
    let data = if tag == b'W' {
        let len = socket.read_u32().await.map_err(runtime)? as usize;
        if len > limit.min(4 << 20) {
            return Err(invalid("oversized worker blob"));
        }
        let mut data = vec![0; len];
        socket.read_exact(&mut data).await.map_err(runtime)?;
        Payload::Small(data)
    } else {
        let raw = read(socket, 4096).await?;
        let path = Path::new(std::ffi::OsStr::from_bytes(&raw));
        let (root, relative) = if path.is_absolute() {
            let temp = process.temp.path();
            (temp, path.strip_prefix(temp).map_err(|_| invalid("blob outside worker scratch"))?)
        } else {
            (stage.root.path(), path)
        };
        let (root, path) = (root.to_owned(), relative.to_owned());
        let directory = (tag == b'T').then_some(stage.scratch_bytes);
        tokio::task::spawn_blocking(move || load(root, path, limit, directory)).await.map_err(runtime)??
    };
    let d = match data {
        Payload::Small(bytes) => blobs.capture(bytes.into()).await?,
        Payload::Large(file, len) => blobs.file(file, len, limit).await?,
    };
    socket.write_all(&d).await.map_err(runtime)
}
