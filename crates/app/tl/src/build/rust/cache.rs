//! Where executables come from: what this machine got from a store before, that store, or a build that is then put into
//! the store.
use std::fs::{self, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Digest, Hash, Map, Result, Set, digest, invalid, runtime};
use tl_engine::ProjectStore;
use tl_graph::{DesiredGraph, OpKind, Runtime};
use tl_run::StoreId;

use super::{Build, KEEP, Toolchain, cache, host_target};
use crate::build::system::{self, SystemEnv};
use crate::paths::{has_private_dir, hit, private_dir, sweep};
use crate::source::{Tree, blocking};

/// Questions to the store at once.
const PROBES: usize = 16;
/// The SDK that belongs to this binary, which its build script names.
const SDK: &str = env!("TL_RS_WORKER_FINGERPRINT");

/// The name of an executable in the store. Any machine can tell it, so no compiler is part of it. `parts` are all that
/// is no file.
pub(super) fn artifact_key(sdk: &str, parts: [&str; 5], inputs: &Map<String, Hash>) -> Hash {
    let mut key = Digest::new("rust-artifact-v1");
    for part in [env!("CARGO_PKG_VERSION"), sdk].into_iter().chain(parts) {
        key.add(part.as_bytes());
    }
    inputs.iter().flat_map(|(path, hash)| [path, hash]).for_each(|part| key.add(part.as_bytes()));
    key.finish()
}

/// The place of an executable that comes from a store. Each store has its own: whoever can write to one decides what
/// runs for its projects, but not for those of another.
#[derive(Clone)]
pub(super) struct Fetched {
    /// Every directory that leads to it starting at the rust build cache, the outer ones first.
    dirs: [PathBuf; 4],
    binary: PathBuf,
}

impl Fetched {
    pub(super) fn of(store: &StoreId, key: &Hash) -> Result<Self> {
        let base = cache()?;
        let all = base.join("fetched");
        let own = all.join(&digest("build-store-v1", [&store.0])[..32]);
        let dir = own.join(host_target());
        let binary = dir.join(key);
        Ok(Self { dirs: [base, all, own, dir], binary })
    }

    /// The executable if it is here, which counts as a use of it and of its directories, so that no sweep takes them.
    /// Nothing is used through a link, which could lead to a program of somebody else.
    fn find(&self) -> Result<Option<PathBuf>> {
        for dir in &self.dirs {
            if !(has_private_dir(dir)? && hit(dir)?) {
                return Ok(None);
            }
        }
        let place = self.binary.display();
        match fs::symlink_metadata(&self.binary) {
            Ok(meta) if meta.is_file() => Ok(hit(&self.binary)?.then(|| self.binary.clone())),
            Ok(_) => Err(invalid(format!("this has to be an executable and no link, delete it: {place}"))),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(runtime(format!("{error}: {place}"))),
        }
    }

    /// Keep an executable of the store here. It is complete as soon as it has its name.
    fn keep(&self, binary: &[u8]) -> Result<PathBuf> {
        for dir in &self.dirs {
            private_dir(dir)?;
            hit(dir)?;
        }
        let [_, all, _, dir] = &self.dirs;
        sweep(all, KEEP)?;
        sweep(dir, KEEP)?;
        let mut staged = tempfile::NamedTempFile::new_in(dir).map_err(runtime)?;
        staged.write_all(binary).map_err(runtime)?;
        staged.as_file().set_permissions(Permissions::from_mode(0o755)).map_err(runtime)?;
        staged.as_file().sync_all().map_err(runtime)?;
        // Nobody can start a file that is open for writing. This replaces a link instead of following it.
        staged.into_temp_path().persist(&self.binary).map_err(runtime)?;
        Ok(self.binary.clone())
    }
}

impl Build {
    pub(super) fn of(tree: Arc<Tree>, entry: String, symbol: String) -> Result<Self> {
        let symbols = Set::from([symbol.clone()]);
        let (inputs, wrapper, profile, lock) = tl_leaf::rust_worker(&*tree.view, &entry, &symbols)?;
        let system = system::env_key(&tree.dir)?.unwrap_or_default();
        let [cargo, locked] = [&profile, &lock].map(|part| part.as_deref().unwrap_or_default());
        let key = artifact_key(SDK, [&entry, &wrapper, cargo, locked, &system], &inputs);
        Ok(Self { tree, entry, symbol, inputs, wrapper, profile, lock, key })
    }

    /// Build it here, for everybody who has the store.
    async fn make(
        self: &Arc<Self>,
        store: Option<&ProjectStore>,
        system: Option<&SystemEnv>,
    ) -> Result<PathBuf> {
        let (this, system, shared) = (self.clone(), system.cloned(), store.is_some());
        let built = blocking(move || {
            let (Self { entry, symbol, .. }, target) = (&*this, host_target());
            let missing = format!(
                "the store has no precompiled binary of {symbol} in {entry} for {target}, and no local Rust toolchain can build it"
            );
            let tools = Toolchain::find(this.profile.is_some(), system.as_ref());
            this.compile(&tools.map_err(|error| if shared { error.context(&missing) } else { error })?)
        });
        let built = built.await?;
        let Some(store) = store else { return Ok(built) };
        let binary = blocking(move || fs::read(built).map(Bytes::from).map_err(runtime)).await?;
        store.put_build(&host_target(), &self.key, binary.clone()).await?;
        let fetched = Fetched::of(&store.id, &self.key)?;
        blocking(move || fetched.keep(&binary)).await
    }
}

/// The executable that runs `symbol` of the Rust file `entry`: from this machine, from the store, or built here and
/// then put into the store.
pub async fn resolve(
    tree: &Arc<Tree>,
    entry: &str,
    symbol: &str,
    store: Option<&ProjectStore>,
    system: Option<&SystemEnv>,
) -> Result<PathBuf> {
    let (tree, entry, symbol) = (tree.clone(), entry.to_owned(), symbol.to_owned());
    let build = Arc::new(blocking(move || Build::of(tree, entry, symbol)).await?);
    if let Some(store) = store {
        let fetched = Fetched::of(&store.id, &build.key)?;
        let here = fetched.clone();
        if let Some(known) = blocking(move || here.find()).await? {
            return Ok(known);
        }
        if let Some(binary) = store.get_build(&host_target(), &build.key).await? {
            return blocking(move || fetched.keep(&binary)).await;
        }
    }
    build.make(store, system).await
}

/// Every Rust operation of a graph by its file and symbol, also inside of loops. Only Python has actors.
pub fn operations(graph: &DesiredGraph) -> Set<(String, String)> {
    let found = graph.nodes.values().flat_map(|node| match &node.kind {
        OpKind::Compute { runtime: Runtime::Rust, call, .. } => {
            Set::from([(call.file.clone(), call.symbol.clone())])
        }
        OpKind::Loop { body, .. } => operations(body),
        _ => Set::new(),
    });
    found.collect()
}

/// Build the Rust operations of `graph` that the store does not have for machines like this one. Without a compiler
/// here, or without pixi for a project that needs it, the first worker that can builds it.
pub async fn precompile(tree: Arc<Tree>, graph: &DesiredGraph, store: &ProjectStore) -> Result<()> {
    let wanted = operations(graph);
    if wanted.is_empty() {
        return Ok(());
    }
    let dir = tree.dir.clone();
    let builds = blocking(move || {
        let builds = wanted.into_iter().map(|(entry, symbol)| Build::of(tree.clone(), entry, symbol));
        builds.collect::<Result<Vec<_>>>()
    });
    // The store comes first: this happens before every run, and it usually has everything.
    let probes = builds.await?.into_iter().map(|build| async move {
        let there = store.has_build(&host_target(), &build.key).await?;
        Ok::<_, tl_core::Error>((!there).then(|| Arc::new(build)))
    });
    let missing: Vec<_> = stream::iter(probes).buffered(PROBES).try_collect().await?;
    let missing: Vec<_> = missing.into_iter().flatten().collect();
    if missing.is_empty() {
        return Ok(());
    }
    let package = missing.iter().any(|build| build.profile.is_some());
    let system = blocking(move || {
        let able = Toolchain::find(package, None).is_ok()
            && (system::env_key(&dir)?.is_none() || system::available());
        able.then(|| system::environment(&dir)).transpose()
    });
    let Some(system) = system.await? else { return Ok(()) };
    for build in missing {
        build.make(Some(store), system.as_ref()).await?;
    }
    Ok(())
}
