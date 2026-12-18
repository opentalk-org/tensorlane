//! Local bootstrap owns socket lifetime. Catalog fencing and reconciliation
//! remain in the store, and all client operations use the same session.
use super::{Authorized, Credential, Permission, Registry, session};
use rustix::process::geteuid;
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tl_coord::Project;
use tl_core::{Error, Result, invalid, runtime};
use tl_run::{Caller, StoreId};
use tl_storage::Local;
use tl_store::Store;
use tokio::{
    net::UnixListener,
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep_until},
};

const IDLE: Duration = Duration::from_secs(60);
const MAX_CLIENTS: usize = 32;

struct Binding {
    listener: UnixListener,
    _owner: SocketOwner,
}

struct SocketOwner {
    lock: File,
    socket: tl_net::HostSocket,
    inode: u64,
}

impl Drop for SocketOwner {
    fn drop(&mut self) {
        // Never unlink a replacement, even when shutting down after an error.
        if fs::symlink_metadata(&self.socket)
            .is_ok_and(|m| m.ino() == self.inode && m.file_type().is_socket())
        {
            let _ = fs::remove_file(&self.socket);
        }
        // A child being launched can retain a copy until exec. Finish
        // socket cleanup under the lock before allowing a new owner.
        let _ = self.lock.unlock();
    }
}

fn acquire(root: &Path) -> Result<Option<File>> {
    let dir = fs::symlink_metadata(root).map_err(runtime)?;
    if !dir.is_dir() || dir.uid() != geteuid().as_raw() || dir.mode() & 0o022 != 0 {
        return Err(invalid("store must be an owner-controlled directory"));
    }
    if !root.join("host.lock").try_exists().map_err(runtime)?
        && !root.join("catalog").try_exists().map_err(runtime)?
        && fs::read_dir(root).map_err(runtime)?.next().is_some()
    {
        return Err(invalid("refusing to initialize over existing store contents"));
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(root.join("host.lock"))
        .map_err(runtime)?;
    let metadata = file.metadata().map_err(runtime)?;
    if !metadata.is_file() || metadata.nlink() != 1 || metadata.uid() != dir.uid() {
        return Err(invalid("invalid host lock"));
    }
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(e)) => Err(runtime(e)),
    }
}

fn bind(root: &Path, lock: File) -> Result<Binding> {
    let socket = tl_net::HostSocket::new(root)?;
    match fs::symlink_metadata(&socket) {
        Ok(m) if m.file_type().is_socket() && m.uid() == geteuid().as_raw() => {
            fs::remove_file(&socket).map_err(runtime)?;
        }
        Ok(_) => return Err(invalid("refusing to replace non-host socket path")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(runtime(e)),
    }
    let listener = UnixListener::bind(&socket).map_err(runtime)?;
    let inode = fs::symlink_metadata(&socket).map_err(runtime)?.ino();
    let owner = SocketOwner { lock, socket, inode };
    fs::set_permissions(&owner.socket, fs::Permissions::from_mode(0o600)).map_err(runtime)?;
    Ok(Binding { listener, _owner: owner })
}

async fn open(root: &Path) -> Result<Project<Local>> {
    let catalog = root.join("catalog");
    let objects = root.join("objects");
    let existing = match fs::symlink_metadata(&catalog) {
        Ok(m) if m.is_dir() => {
            for (path, directory) in
                [(&objects, true), (&catalog, true), (&catalog.join("catalog.sqlite"), false)]
            {
                let meta = fs::symlink_metadata(path).map_err(|_| invalid("incomplete existing store"))?;
                let expected = if directory { meta.is_dir() } else { meta.is_file() && meta.nlink() == 1 };
                if !expected || meta.uid() != geteuid().as_raw() || meta.mode() & 0o022 != 0 {
                    return Err(invalid("invalid store layout"));
                }
            }
            true
        }
        Ok(_) => return Err(invalid("invalid catalog directory")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            for item in fs::read_dir(root).map_err(runtime)? {
                let item = item.map_err(runtime)?;
                if item.file_name() == ".gitignore"
                    && item.file_type().map_err(runtime)?.is_file()
                    && fs::read(item.path()).map_err(runtime)? == b"*\n"
                {
                    continue;
                }
                if item.file_name() != "host.lock" {
                    return Err(invalid("refusing to initialize over existing store contents"));
                }
            }
            false
        }
        Err(e) => return Err(runtime(e)),
    };
    // A custom store inside a checkout must stay invisible when the next
    // command selects a different store. Never replace an existing rule.
    let rule = root.join(".gitignore");
    if !rule.try_exists().map_err(runtime)? {
        use std::io::Write;
        let mut ignore = File::create_new(rule).map_err(runtime)?;
        ignore.write_all(b"*\n").map_err(runtime)?;
        ignore.sync_all().map_err(runtime)?;
    }
    let (fs, mut delete) = Local::open(objects, 4, 64 << 20)?;
    let store = if existing { Store::open(catalog, fs)? } else { Store::create(catalog, fs)? };
    // Finish recovery before publishing the socket. An error leaves the
    // catalog intact and prevents admission, including on the next opener.
    store.recover_local_runs()?;
    let mut after = String::new();
    while let Some(next) = store.recover_uploads(&after).await? {
        after = next;
    }
    while store.sweep(&mut delete).await? > 0 {}
    // The launcher binds this private process to the checkout at spawn.
    // A public operation cannot change the directory or supply a host path.
    Project::new(store, std::env::current_dir().map_err(runtime)?, root.into())
}

struct LocalRegistry {
    project: Project<Local>,
    principal: String,
    allowed: &'static [Permission],
}

impl Registry for LocalRegistry {
    type Owner = Project<Local>;

    fn authorize(
        &self,
        credential: &Credential,
        store: &StoreId,
        permission: Permission,
    ) -> Result<Authorized<'_, Self::Owner>> {
        if credential.0 != self.principal
            || store != self.project.store()
            || !self.allowed.contains(&permission)
        {
            return Err(Error::PermissionDenied("unauthorized project operation".into()));
        }
        Ok((&self.project, Caller { principal: self.principal.clone(), store: store.clone() }))
    }
}

/// Run the private role of the launcher. A competing opener connects to the
/// winner. Never inherit a terminal session, client input or a Git checkout lock.
pub fn serve_local(
    root: &Path,
    launch: tl_coord::Launch<Local>,
    build: tl_coord::Build,
    actor: tl_coord::StartActor<Local>,
    query: impl FnOnce() -> Result<tl_coord::QueryNode<Local>>,
) -> Result<()> {
    rustix::process::setsid().map_err(runtime)?;
    // Set before starting runtime threads. The launcher may have inherited
    // a group-writable umask unsuitable for the catalog and payloads.
    rustix::process::umask(rustix::fs::Mode::from_bits_truncate(0o077));
    let Some(lock) = acquire(root)? else { return Ok(()) };
    let executor = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .map_err(runtime)?;
    executor.block_on(async {
        let mut term = signal(SignalKind::terminate()).map_err(runtime)?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(runtime)?;
        let project =
            open(root).await?.with_node(launch, Some(build)).with_actor_node(actor).with_query_node(query()?);
        let binding = bind(root, lock)?;
        serve(binding, project, async {
            tokio::select! { _ = term.recv() => (), _ = interrupt.recv() => () }
        })
        .await
    })
}

async fn serve(binding: Binding, project: Project<Local>, shutdown: impl Future<Output = ()>) -> Result<()> {
    let uid = geteuid().as_raw();
    let principal = format!("uid:{uid}");
    let caller = Caller { principal: principal.clone(), store: project.store().clone() };
    let mut work = project.health(&caller)?;
    let registry = Arc::new(LocalRegistry {
        project,
        principal,
        allowed: &[Permission::Read, Permission::Run, Permission::Edit],
    });
    let mut sessions = JoinSet::new();
    let (stop, _) = watch::channel(());
    let mut idle = Instant::now() + IDLE;
    let busy = |state: &tl_api::Health| state.active_queries != 0 || state.active_runs != 0;
    tokio::pin!(shutdown);
    loop {
        let quiet = sessions.is_empty() && !busy(&work.borrow_and_update());
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            Some(done) = sessions.join_next(), if !sessions.is_empty() => {
                done.map_err(|_| runtime("session task failed"))?;
                idle = Instant::now() + IDLE;
            }
            changed = work.changed() => {
                changed.map_err(|_| runtime("lost project owner"))?;
                idle = Instant::now() + IDLE;
            }
            socket = binding.listener.accept(), if sessions.len() < MAX_CLIENTS => {
                let (socket, _) = socket.map_err(runtime)?;
                let Ok(lanes) = tl_net::unix(socket, uid, &session::windows()) else { continue };
                // Derive the principal only after checking SO_PEERCRED.
                let registry = registry.clone();
                let credential = Credential(format!("uid:{uid}"));
                let stopped = stop.subscribe();
                sessions.spawn(async move {
                    session::serve(lanes, &*registry, &credential, registry.project.store(), stopped).await;
                });
            }
            () = sleep_until(idle), if quiet => break,
        }
    }
    // Stop taking requests. Allow finite reads to drain, but never let a
    // stalled peer or subscription hold the socket lock indefinitely.
    // Reject new connects while retaining ownership until the last read
    // releases the catalog. A new launcher can then retry the stale path.
    drop(binding.listener);
    drop(stop);
    let drain = async { while sessions.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_secs(2), drain).await.is_err() {
        sessions.shutdown().await;
    }
    while busy(&work.borrow_and_update()) {
        work.changed().await.map_err(runtime)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
