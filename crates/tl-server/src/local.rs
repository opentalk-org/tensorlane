//! Local bootstrap owns socket lifetime. Catalog fencing and reconciliation
//! remain in the store, and all client operations use the same session.
use super::{Credential, session};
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
use tl_core::{Result, invalid, runtime};
use tl_run::Caller;
use tl_storage::{Local, Provider, R2};
use tl_store::Store;
use tokio::{
    net::UnixListener,
    signal::unix::{SignalKind, signal},
};
#[cfg(test)]
use {super::Registry, tl_core::Error, tl_run::StoreId, tokio::sync::watch};

/// A private host exits after this long without clients or work.
const IDLE: Duration = Duration::from_secs(60);

struct Binding {
    /// `tl` commands, in frames.
    listener: UnixListener,
    /// The same operations over HTTP (`session::http`).
    api: UnixListener,
    _owner: SocketOwner,
}

struct SocketOwner {
    lock: File,
    sockets: Vec<(tl_net::HostSocket, u64)>,
}

impl Drop for SocketOwner {
    fn drop(&mut self) {
        // Never unlink a replacement, even when shutting down after an error.
        for (socket, inode) in &self.sockets {
            if fs::symlink_metadata(socket).is_ok_and(|m| m.ino() == *inode && m.file_type().is_socket()) {
                let _ = fs::remove_file(socket);
            }
        }
        // A child being launched can retain a copy until exec. Finish
        // socket cleanup under the lock before allowing a new owner.
        let _ = self.lock.unlock();
    }
}

pub(super) fn acquire(root: &Path) -> Result<Option<File>> {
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
        // An interrupted `tl store rm` finishes before anything opens the store.
        Ok(()) => remove::resume(root).map(|()| Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(e)) => Err(runtime(e)),
    }
}

fn bind(root: &Path, lock: File) -> Result<Binding> {
    let mut owner = SocketOwner { lock, sockets: Vec::new() };
    let mut listen = |name| {
        let (listener, socket) = listen(tl_net::HostSocket::named(root, name)?)?;
        owner.sockets.push(socket);
        Ok::<_, tl_core::Error>(listener)
    };
    // The API first: a client that finds `host.sock` finds both.
    let api = listen("api.sock")?;
    let listener = listen("host.sock")?;
    Ok(Binding { listener, api, _owner: owner })
}

/// Listen for this account only, replacing what a dead owner left.
fn listen(socket: tl_net::HostSocket) -> Result<(UnixListener, (tl_net::HostSocket, u64))> {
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
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).map_err(runtime)?;
    Ok((listener, (socket, inode)))
}

pub(super) async fn open_at(
    root: &Path,
    remote: bool,
    repository: std::path::PathBuf,
    auth: Option<&mut crate::identity::Authority>,
) -> Result<(Project<Provider>, Option<tl_store::Cleanup>)> {
    let postgres = auth.as_ref().and_then(|a| a.config.postgres.as_ref());
    let catalog = root.join("catalog");
    let marker = catalog.join("postgres");
    let binding = if marker.try_exists().map_err(runtime)? { marker } else { catalog.join("catalog.sqlite") };
    let backend = match auth.as_ref() {
        Some(a) => a.config.owner_objects(remote)?,
        None if remote => Some((R2::open(tl_storage::OWNER_REQUESTS, 64 << 20)?, None)),
        None => None,
    };
    if postgres.is_some() && backend.is_none() {
        return Err(invalid("PostgreSQL requires a shared payload location"));
    }
    let objects = root.join("objects");
    let existing = match fs::symlink_metadata(&catalog) {
        Ok(m) if m.is_dir() => {
            for (path, directory) in [(&objects, true), (&catalog, true), (&binding, false)] {
                if path == &objects && postgres.is_some() && !objects.try_exists().map_err(runtime)? {
                    continue;
                }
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
    let (fs, delete) = if let Some((r2, delete)) = backend {
        if !existing && postgres.is_none() {
            fs::create_dir(objects).map_err(runtime)?;
        }
        (Provider::R2(Box::new(r2)), delete)
    } else {
        let (local, delete) = Local::open(objects, 4, 64 << 20)?;
        (Provider::Local(local), Some(delete))
    };
    let store = match postgres {
        Some(config) => Store::postgres(&catalog, fs, config)?,
        None if existing => Store::open(catalog, fs)?,
        None => Store::create(catalog, fs)?,
    };
    if let Some(auth) = auth {
        if let Some(control) = store.admin().control() {
            auth.bind(control)?;
        }
        tl_coord::recover_backup(&store, &repository)?;
    }
    // Finish recovery before publishing the socket. An error leaves the
    // catalog intact and prevents admission, including on the next opener.
    store.recover_local_runs()?;
    let mut after = String::new();
    while let Some(next) = store.collector().recover_uploads(&after).await? {
        after = next;
    }
    let cleanup = delete.map(tl_store::Cleanup::new);
    if let Some(owner) = &cleanup {
        store.collector().recover_cleanup(owner).await?;
    }
    Ok((Project::new(store, repository, root.into())?, cleanup))
}

async fn open(root: &Path, remote: bool) -> Result<Project<Provider>> {
    let (project, cleanup) = open_at(root, remote, std::env::current_dir().map_err(runtime)?, None).await?;
    Ok(project.with_cleanup(cleanup))
}

/// Run the private role of the launcher. A competing opener connects to the
/// winner. Never inherit a terminal session, client input or a Git checkout lock.
pub fn serve_local(
    root: &Path,
    embedded: Embedded,
    profile: Option<String>,
    sample: Option<Vec<(tl_api::EditRequest, Vec<arrow_array::RecordBatch>)>>,
) -> Result<()> {
    rustix::process::setsid().map_err(runtime)?;
    // Set before starting runtime threads. The launcher may have inherited
    // a group-writable umask unsuitable for the catalog and payloads.
    rustix::process::umask(rustix::fs::Mode::from_bits_truncate(0o077));
    let Some(lock) = acquire(root)? else { return Ok(()) };
    let executor = crate::owner_runtime()?;
    executor.block_on(async {
        let mut term = signal(SignalKind::terminate()).map_err(runtime)?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(runtime)?;
        let parts = (embedded.node)(root)?;
        let remote = sample.is_none() && profile.is_some();
        let project = embedded.attach(open(root, remote).await?, parts);
        let scratch = sample.is_some();
        let count = sample.as_ref().map_or(0, Vec::len);
        if let Some(inputs) = sample {
            let caller = Caller::unlimited(format!("uid:{}", geteuid().as_raw()), project.store().clone());
            for (edit, rows) in inputs {
                project
                    .edit(&caller, edit, |schema| {
                        futures::stream::iter(rows.into_iter().map(move |batch| {
                            if schema.fields().len() != batch.num_columns()
                                || schema
                                    .fields()
                                    .iter()
                                    .zip(batch.schema().fields())
                                    .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
                            {
                                return Err(invalid("saved input schema changed before preview"));
                            }
                            arrow_array::RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
                                .map_err(runtime)
                        }))
                    })
                    .await?;
            }
        }
        let binding = bind(root, lock)?;
        let attached = async {
            if !scratch {
                return std::future::pending::<()>().await;
            }
            // A scratch checkout belongs to the requesting editor. Close
            // its owner even if the editor exits without sending a signal.
            let (close, done) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || {
                let _ = io::Read::read(&mut io::stdin(), &mut [0]);
                let _ = close.send(());
            });
            let _ = done.await;
        };
        if scratch {
            use io::Write;
            let mut out = io::stdout().lock();
            writeln!(out, "{}", serde_json::json!({"root":root.parent(),"inputs":count})).map_err(runtime)?;
            out.flush().map_err(runtime)?;
        }
        let mut registry = LocalRegistry::new(project, root, scratch);
        if !scratch {
            registry = registry.with_apps(embedded.gateways, root);
        }
        serve(binding, registry, scratch, profile, async {
            tokio::select! { _ = term.recv() => (), _ = interrupt.recv() => (), _ = attached => () }
        })
        .await
    })
}

pub async fn open_local_project(store_dir: &Path, repo_root: &Path) -> Result<Arc<Project<Provider>>> {
    let (project, cleanup) = open_at(store_dir, false, repo_root.to_path_buf(), None).await?;
    Ok(Arc::new(project.with_cleanup(cleanup)))
}

async fn serve(
    binding: Binding,
    registry: LocalRegistry,
    scratch: bool,
    payload_profile: Option<String>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let (local, releases) = session::http::Local::new(registry)?;
    serve_sessions(binding, local, releases, scratch, payload_profile, Some(IDLE), shutdown).await
}

pub(crate) mod attached;
mod overview;
mod owner;
pub(super) mod remove;
mod search;
mod serve;
pub use attached::{Attach, AttachFuture, Ended, Release, ReleaseFuture};
pub use owner::{Embedded, NodeParts, StartGateways};
pub(crate) use owner::{Entered, LocalRegistry, Releases, Tenure};
use serve::serve_sessions;
pub(crate) mod workbench;

#[cfg(test)]
mod tests;
