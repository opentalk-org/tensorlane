//! Requests for blobs, which share the socket of a call with its output. User code names a file by its path,
//! and that is resolved below the directories of the worker without following a link.
use std::fs::File;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use rustix::fs::{AtFlags, Mode, OFlags, openat, unlinkat};
use tl_core::{Map, Result, invalid, runtime};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use super::archive::{encode, open_below};
use super::clock::{Broken, Clock};
use super::frame::{receive_data, receive_record, send_record};
use crate::exec::{Blobs, Descriptor, DiskSpace, PACKED};

const PATH: usize = 4096;
/// Directory in the scratch space of a worker for the blobs that it opens as files.
pub(super) const DIR: &str = "blobs";

pub(super) fn is_request(tag: u8) -> bool {
    matches!(tag, b'R' | b'M' | b'W' | b'P' | b'T')
}

/// Blobs that a worker sees as files.
pub(super) struct Mounts {
    path: PathBuf,
    /// Held open, so that the worker cannot put another directory in its place.
    dir: File,
    files: Map<Descriptor, (String, DiskSpace)>,
}

impl Mounts {
    /// Call this before the worker runs.
    pub fn new(scratch: &Path) -> Result<Self> {
        let path = scratch.join(DIR);
        std::fs::create_dir(&path).map_err(runtime)?;
        Ok(Self { dir: File::open(&path).map_err(runtime)?, path, files: Map::new() })
    }

    async fn grant(&mut self, blobs: &Blobs, descriptor: Descriptor) -> Result<PathBuf> {
        if let Some((name, _)) = self.files.get(&descriptor) {
            return Ok(self.path.join(name));
        }
        let len = u64::from_le_bytes(std::array::from_fn(|i| descriptor[44 + i]));
        let name = format!("{}.blob", self.files.len());
        // A worker can only name what is in its input, and this fails before anything is written otherwise.
        let space = blobs.reserve(len)?;
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = openat(&self.dir, &name, flags, Mode::from_raw_mode(0o444)).map_err(runtime)?;
        if let Err(error) = blobs.copy(&descriptor, file.into()).await {
            // The answer to the worker is this error, so a file that is left over does no harm.
            let _ = unlinkat(&self.dir, &name, AtFlags::empty());
            return Err(error);
        }
        let path = self.path.join(&name);
        self.files.insert(descriptor, (name, space));
        Ok(path)
    }

    /// Delete the files. Their space belonged to the unit that ends.
    pub fn clear(&mut self) -> Result<()> {
        for (name, _) in std::mem::take(&mut self.files).into_values() {
            unlinkat(&self.dir, &name, AtFlags::empty()).map_err(runtime)?;
        }
        Ok(())
    }
}

/// What a worker may reach through its requests.
pub(super) struct Reach<'a> {
    pub blobs: &'a Arc<Blobs>,
    pub mounts: &'a mut Mounts,
    /// The private directory of the worker, for absolute paths.
    pub scratch: PathBuf,
    /// Its working directory, for relative ones.
    pub dir: PathBuf,
}

/// Answer the request that `tag` started. A request that breaks the rules is an error of the worker.
pub(super) async fn serve(
    tag: u8,
    socket: &mut UnixStream,
    reach: &mut Reach<'_>,
    clock: &mut Clock,
) -> std::result::Result<(), Broken> {
    match tag {
        b'R' => {
            let descriptor = clock.worker(descriptor(socket)).await?;
            let range = async {
                let start = socket.read_u64().await.map_err(runtime)?;
                Ok(start..socket.read_u64().await.map_err(runtime)?)
            };
            let range = clock.worker(range).await?;
            let data = clock.host(reach.blobs.read(&descriptor, range)).await.map_err(blame)?;
            clock.worker(send_record(socket, &data)).await
        }
        b'M' => {
            let descriptor = clock.worker(descriptor(socket)).await?;
            let path = clock.host(reach.mounts.grant(reach.blobs, descriptor)).await.map_err(blame)?;
            clock.worker(send_record(socket, path.as_os_str().as_bytes())).await
        }
        _ => {
            let data = if tag == b'W' {
                clock.worker(receive_data(socket, PACKED as usize)).await?.into()
            } else {
                let path = clock.worker(receive_record(socket, PATH)).await?;
                let path = PathBuf::from(std::ffi::OsStr::from_bytes(&path));
                clock.host(load(reach, path, tag == b'T')).await.map_err(blame)?
            };
            let descriptor = clock.host(reach.blobs.write(data)).await?;
            clock.worker(async { socket.write_all(&descriptor).await.map_err(runtime) }).await
        }
    }
}

/// The request itself was wrong, or the blob is gone. A new process may do better.
fn blame(broken: Broken) -> Broken {
    match broken {
        Broken::Host(error) => Broken::Worker(error),
        other => other,
    }
}

async fn descriptor(socket: &mut UnixStream) -> Result<Descriptor> {
    let mut descriptor = [0; 52];
    socket.read_exact(&mut descriptor).await.map_err(runtime)?;
    Ok(descriptor)
}

/// Read a file of the worker, or a directory as an archive.
async fn load(reach: &Reach<'_>, path: PathBuf, directory: bool) -> Result<Bytes> {
    let (root, path) = if path.is_absolute() {
        let inside = path.strip_prefix(&reach.scratch);
        let inside = inside.map_err(|_| invalid("a blob lies outside the directory of its worker"))?;
        (reach.scratch.clone(), inside.to_owned())
    } else {
        (reach.dir.clone(), path)
    };
    let (out, room, largest) = (reach.blobs.scratch().to_owned(), reach.blobs.room(), reach.blobs.largest());
    let read = move || {
        let root = File::open(root).map_err(runtime)?;
        let mut file = open_below(&root, &path)?;
        if directory {
            if !file.metadata().map_err(runtime)?.is_dir() {
                return Err(invalid("expected a directory"));
            }
            file = encode(&file, &out, room.min(largest))?;
        }
        let meta = file.metadata().map_err(runtime)?;
        if !meta.is_file() || meta.len() > largest {
            let limit = format!("a blob has to be a file of at most {largest} bytes, the memory of its unit");
            return Err(invalid(limit));
        }
        let mut data = Vec::with_capacity(meta.len() as usize);
        file.take(meta.len() + 1).read_to_end(&mut data).map_err(runtime)?;
        if data.len() as u64 != meta.len() {
            return Err(invalid("a blob changed during its upload"));
        }
        Ok(Bytes::from(data))
    };
    tokio::task::spawn_blocking(read).await.map_err(runtime)?
}
