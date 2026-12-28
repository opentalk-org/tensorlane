//! One optional read-only mount per process. FUSE callbacks enqueue kernel
//! replies, never perform storage I/O or hold owner credentials. Only the
//! active invocation may service reads, through its normal blob grants.
use fuser::{
    BackgroundSession, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyData, ReplyEntry, Request,
};
use rustix::io::Errno;
use std::{
    ffi::OsStr,
    ops::Range,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};
use tempfile::TempDir;
use tl_core::{Map, Result, invalid, runtime};
use tl_net::Sealed;
use tl_pack::WorkerBlobs;
use tokio::{net::UnixStream, sync::mpsc};

type Descriptor = [u8; 52];

#[derive(Default)]
struct Files {
    next: u64,
    names: Map<String, u64>,
    files: Map<u64, Descriptor>,
}

struct Read {
    descriptor: Descriptor,
    range: Range<u64>,
    reply: ReplyData,
}

struct View {
    index: Arc<Mutex<Files>>,
    reads: mpsc::Sender<Read>,
}

fn length(d: &Descriptor) -> u64 {
    u64::from_le_bytes(d[44..].try_into().unwrap())
}

fn attr(ino: u64, size: u64) -> FileAttr {
    FileAttr {
        ino,
        size,
        blocks: size.div_ceil(512),
        blksize: 256 << 10,
        atime: UNIX_EPOCH,
        mtime: UNIX_EPOCH,
        ctime: UNIX_EPOCH,
        crtime: UNIX_EPOCH,
        kind: if ino == 1 { FileType::Directory } else { FileType::RegularFile },
        perm: if ino == 1 { 0o500 } else { 0o400 },
        nlink: if ino == 1 { 2 } else { 1 },
        uid: rustix::process::getuid().as_raw(),
        gid: rustix::process::getgid().as_raw(),
        rdev: 0,
        flags: 0,
    }
}

impl Filesystem for View {
    fn lookup(&mut self, _: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let files = self.index.lock().unwrap();
        if parent == 1
            && let Some(ino) = name.to_str().and_then(|n| files.names.get(n))
        {
            reply.entry(&Duration::ZERO, &attr(*ino, length(&files.files[ino])), 1);
        } else {
            reply.error(Errno::NOENT.raw_os_error());
        }
    }

    fn getattr(&mut self, _: &Request<'_>, ino: u64, _: Option<u64>, reply: ReplyAttr) {
        if ino == 1 {
            reply.attr(&Duration::ZERO, &attr(1, 0));
        } else if let Some(d) = self.index.lock().unwrap().files.get(&ino) {
            reply.attr(&Duration::ZERO, &attr(ino, length(d)));
        } else {
            reply.error(Errno::NOENT.raw_os_error());
        }
    }

    fn read(
        &mut self,
        _: &Request<'_>,
        ino: u64,
        _: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        let Some(descriptor) = self.index.lock().unwrap().files.get(&ino).copied() else {
            return reply.error(Errno::NOENT.raw_os_error());
        };
        let Ok(start) = u64::try_from(offset) else { return reply.error(Errno::INVAL.raw_os_error()) };
        let end = length(&descriptor).min(start + size as u64);
        if start >= end {
            return reply.data(&[]);
        }
        if let Err(e) = self.reads.blocking_send(Read { descriptor, range: start..end, reply }) {
            e.0.reply.error(Errno::IO.raw_os_error());
        }
    }
}

pub(super) struct Mount {
    index: Arc<Mutex<Files>>,
    reads: tokio::sync::Mutex<mpsc::Receiver<Read>>,
    _session: BackgroundSession,
    root: TempDir,
}

impl Mount {
    pub async fn open(parent: &Path) -> Result<Option<Self>> {
        if std::env::var_os("TL_FUSE").as_deref() != Some(OsStr::new("1")) {
            return Ok(None);
        }
        let parent = parent.to_owned();
        tokio::task::spawn_blocking(move || {
            let root = TempDir::new_in(parent).map_err(runtime)?;
            let index = Arc::new(Mutex::new(Files::default()));
            let (reads, receiver) = mpsc::channel(8);
            let options = [
                MountOption::RO,
                MountOption::NoExec,
                MountOption::NoDev,
                MountOption::NoSuid,
                MountOption::DefaultPermissions,
            ];
            let view = View { index: index.clone(), reads };
            // Unprivileged hosts may have /dev/fuse but no mount permission.
            // Leave TL_FUSE unset for the worker so its path wrapper is used.
            let Ok(session) = fuser::spawn_mount2(view, root.path(), &options) else { return Ok(None) };
            Ok(Some(Self { index, reads: tokio::sync::Mutex::new(receiver), _session: session, root }))
        })
        .await
        .map_err(runtime)?
    }

    pub fn path(&self) -> &Path {
        self.root.path()
    }

    pub fn reset(&self) -> Result<()> {
        let mut files = self.index.lock().map_err(runtime)?;
        files.names.clear();
        // Never reuse inode numbers, even across turns of the same session.
        files.files.clear();
        Ok(())
    }

    pub fn grant(&self, name: String, descriptor: Descriptor) -> Result<PathBuf> {
        let mut files = self.index.lock().map_err(runtime)?;
        if !files.names.contains_key(&name) {
            let inode = files.next.max(1).checked_add(1).ok_or_else(|| invalid("inode limit exceeded"))?;
            files.next = inode;
            files.names.insert(name.clone(), inode);
            files.files.insert(inode, descriptor);
        }
        Ok(self.path().join(name))
    }
}

pub(super) async fn receive(
    socket: &UnixStream,
    mount: Option<&Mount>,
    blobs: Option<&mut WorkerBlobs<'_>>,
) -> Result<(u8, Option<Sealed>)> {
    let (Some(mount), Some(blobs)) = (mount, blobs) else { return Sealed::receive_tag(socket).await };
    let mut reads = mount.reads.lock().await;
    loop {
        tokio::select! {
            result=Sealed::receive_tag(socket)=>return result,
            request=reads.recv()=>{
                let Read{descriptor,range,reply}=request.ok_or_else(||runtime("blob mount stopped"))?;
                match blobs.read(descriptor,range).await {
                    Ok(bytes)=>reply.data(&bytes),
                    Err(error)=>{
                        reply.error(Errno::IO.raw_os_error());
                        return Err(error);
                    }
                }
            }
        }
    }
}
