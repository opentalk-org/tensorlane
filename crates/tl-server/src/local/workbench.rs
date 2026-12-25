//! One Workbench over many local projects. Each store keeps exactly one
//! owner. Opening a project attaches to its live owner as `tl` commands do,
//! and only when none is live does this process become the owner, as a
//! private host would, serving `tl` commands too. An owned store or an
//! attached grant unused for `IDLE` is given back (see `release`).
//! Listing reads directory metadata and peeks at catalogs read-only
//! (`overview`); it never locks or writes a store.
use super::{
    Embedded, LocalRegistry, acquire,
    attached::{Attach, Attached, Release},
    bind, open_at, overview,
    owner::Tenure,
    search, serve_sessions,
};
use crate::session::{http::Local, ui::Reach};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tl_api::{Access, Visitors};
use tl_core::{Result, invalid, runtime};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep},
};

mod release;
mod remove;
pub(crate) use release::Opened;
use release::{Held, Slot};

/// Each open owner embeds a node and a query worker, so opening is capped.
const MAX_OPEN: usize = 8;
/// A project with no Workbench request for this long is given back: an
/// owned store is released once it is also idle, and an attached grant is
/// dropped so its owner can exit once idle. The private host's own idle
/// exit (60 s) sets the scale. Only Plan mode with auto-refresh (at least
/// every 8 s) and a watched run (every 6 s) poll, so those pages keep their
/// owner; an idle page in another mode lets it go and its next request
/// reopens the store, which costs one open with recovery.
const IDLE: Duration = Duration::from_secs(60);
/// Checkout fingerprints one listing computes at most.
const MAX_FINGERPRINTS: usize = 64;
/// How long one request waits for a store whose lock is held but whose
/// owner does not answer yet: it is starting, recovering or stopping.
const OWNER_WAIT: Duration = Duration::from_secs(10);

/// A project as `tl` resolves it in its folder.
pub struct LocalProject {
    /// The folder relative to the scanned directory; unique per listing.
    pub name: String,
    /// The Git root (or folder) that `tl` commands there use as the repository.
    pub root: PathBuf,
    /// The local store directory, or None for a hosted `alias:project` store.
    pub store: Option<PathBuf>,
    pub branch: String,
}

/// How the Workbench reaches one project's owner.
pub(crate) enum Reached {
    /// This process owns the store; the guard keeps it from stepping down.
    Owned(Opened),
    /// Another `tl` process owns it; requests go to that owner's grant.
    Attached(Arc<Attached>),
}

struct Entry {
    project: LocalProject,
    /// How this process reaches the owner. The lock serializes resolving
    /// this project's owner without blocking other projects; nothing holds
    /// it while waiting for another project.
    slot: tokio::sync::Mutex<Slot>,
    /// The last Workbench request: the least recently used goes first.
    used: Mutex<Instant>,
}

impl Entry {
    fn used(&self) -> Instant {
        *self.used.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub(crate) struct Owners {
    entries: Vec<Entry>,
    embedded: Embedded,
    attach: Attach,
    /// Asks another process's owner to step down (`remove`); None refuses.
    release: Option<Release>,
    profile: Option<String>,
    /// Serializes opening, so the cap holds.
    opening: tokio::sync::Mutex<()>,
    /// The owners this process started; one counts until its store is released.
    tenures: Mutex<Vec<Arc<Tenure>>>,
    pub(crate) visitors: Visitors,
    /// What a visitor without a token may do.
    pub(crate) open: Arc<Access>,
    pub(crate) stop: watch::Receiver<()>,
    sessions: Mutex<JoinSet<Result<()>>>,
    pub(crate) overview: Arc<overview::Overview>,
    pub(crate) search: Arc<search::Search>,
    pub(crate) apps: crate::session::ui::apps::Apps,
    /// The scan's dependency map, kept while its files keep their stats.
    pub(crate) dependencies: Arc<tl_coord::DependencyCache>,
}

impl Owners {
    pub(crate) fn new(
        projects: Vec<LocalProject>,
        embedded: Embedded,
        attach: Attach,
        profile: Option<String>,
        visitors: Visitors,
        stop: watch::Receiver<()>,
    ) -> Result<Self> {
        let now = Instant::now();
        let entry = |project| Entry { project, slot: Default::default(), used: Mutex::new(now) };
        Ok(Owners {
            entries: projects.into_iter().map(entry).collect(),
            embedded,
            attach,
            release: None,
            profile,
            opening: Default::default(),
            tenures: Default::default(),
            open: Arc::new(visitors.access()?),
            visitors,
            stop,
            sessions: Mutex::default(),
            overview: Arc::default(),
            search: Arc::default(),
            apps: Default::default(),
            dependencies: Arc::default(),
        })
    }

    /// After the stop signal: wait until every owner drained its sessions and runs.
    pub(crate) async fn close(&self) -> Result<()> {
        let mut sessions =
            std::mem::take(&mut *self.sessions.lock().map_err(|_| runtime("poisoned owner set"))?);
        while let Some(done) = sessions.join_next().await {
            done.map_err(|_| runtime("owner task failed"))??;
        }
        Ok(())
    }

    pub(crate) fn find(&self, name: &str) -> Option<usize> {
        self.entries.iter().position(|e| e.project.name == name)
    }

    pub(crate) fn branch(&self, index: usize) -> &str {
        &self.entries[index].project.branch
    }

    /// Every listed project's folder name and repository root, for the
    /// dependency map. Reading these never opens a store.
    pub(crate) fn scanned(&self) -> Vec<tl_coord::ScannedProject> {
        let scanned = self.entries.iter().map(|e| &e.project);
        scanned.map(|p| tl_coord::ScannedProject { name: p.name.clone(), root: p.root.clone() }).collect()
    }

    /// The listing never acquires a lock; a live socket of another owner
    /// only marks its running runs as live (see `overview`).
    /// Projects with a store carry their overview row (see `overview`).
    /// `fingerprints` names projects whose checkout fingerprint the caller
    /// compares with an earlier plan check; others are never walked.
    /// Only the projects in `reach` are named.
    pub(crate) async fn list(&self, fingerprints: &[String], reach: &Reach) -> Vec<Value> {
        let mut probes = Vec::new();
        let mut checkouts = Vec::new();
        let mut items: Vec<Value> = self
            .entries
            .iter()
            .filter(|entry| reach.has(&entry.project.name))
            .map(|entry| {
                let LocalProject { name, store, branch, .. } = &entry.project;
                // A project being resolved right now lists as it was before.
                let open = entry.slot.try_lock().is_ok_and(|slot| slot.open());
                let state = match store {
                    _ if open => "open",
                    None => "hosted",
                    // A store whose removal started reads as no store.
                    Some(store) if !store.join("catalog").is_dir() || super::remove::retired(store) => {
                        "empty"
                    }
                    // Opening attaches to another process's live owner or
                    // becomes the owner, so either way it opens on first use.
                    Some(_) => "ready",
                };
                if let (Some(store), "open" | "ready") = (store, state) {
                    if fingerprints.contains(name) && checkouts.len() < MAX_FINGERPRINTS {
                        checkouts.push((name.clone(), entry.project.root.clone(), store.clone()));
                    }
                    let live = state == "open" || store.join("host.sock").exists();
                    probes.push(overview::Probe {
                        name: name.clone(),
                        store: store.clone(),
                        branch: branch.clone(),
                        live,
                    });
                }
                json!({"name": name, "branch": branch, "state": state})
            })
            .collect();
        let overview = self.overview.clone();
        let (rows, prints) = tokio::task::spawn_blocking(move || {
            let rows = overview.rows(&probes);
            let rows = probes.into_iter().map(|p| p.name).zip(rows).collect::<tl_core::Map<_, _>>();
            // The same signal Plan mode polls: equal means an equal proposal.
            let prints = checkouts
                .into_iter()
                .map(|(name, root, store)| {
                    let print = tl_repo::GitRepository::open(&root).and_then(|repo| repo.fingerprint(&store));
                    (name, print.ok().flatten())
                })
                .collect::<tl_core::Map<_, _>>();
            (rows, prints)
        })
        .await
        .unwrap_or_default();
        for item in &mut items {
            let Some(name) = item["name"].as_str().map(str::to_owned) else { continue };
            if let Some(row) = rows.get(&name) {
                item["overview"] = row.clone();
            }
            if let Some(print) = prints.get(&name) {
                item["fingerprint"] = json!(print);
            }
        }
        // A listing without its Dependencies column is still a listing.
        if let Err(error) = crate::session::ui::deps::annotate(self, &mut items).await {
            for item in &mut items {
                item["deps"] = json!({"error": error.to_string()});
            }
        }
        items
    }

    /// Search the head commits of every project in `reach` with a store.
    pub(crate) async fn search(&self, query: String, reach: &Reach) -> Value {
        self.list(&[], reach).await;
        let sources: Vec<search::Source> = self
            .entries
            .iter()
            .filter(|entry| reach.has(&entry.project.name))
            .filter_map(|entry| {
                let (head, git_sha) = overview::indexable(&self.overview, &entry.project.name)?;
                let name = entry.project.name.clone();
                Some(search::Source { name, root: entry.project.root.clone(), head, git_sha })
            })
            .collect();
        let search = self.search.clone();
        tokio::task::spawn_blocking(move || search.query(&sources, &query))
            .await
            .unwrap_or_else(|e| json!({"error": e.to_string()}))
    }

    /// Reach one project's owner: attach to the live owner of its store, or
    /// become the owner when none is. A lock held by an owner that does not
    /// answer yet (starting, recovering or stopping) is retried briefly.
    pub(crate) async fn reach(&self, index: usize) -> Result<Reached> {
        let entry = &self.entries[index];
        *entry.used.lock().map_err(|_| runtime("poisoned project entry"))? = Instant::now();
        let mut slot = match self.settled(entry).await {
            Ok(opened) => return Ok(Reached::Owned(opened)),
            Err(slot) => slot,
        };
        if let Slot::Attached(attached) = &*slot
            && attached.live()
        {
            return Ok(Reached::Attached(attached.clone()));
        }
        // The owner went away; never forward to it again.
        *slot = Slot::Closed;
        let LocalProject { root, store, branch, .. } = &entry.project;
        let deadline = Instant::now() + OWNER_WAIT;
        let mut backoff = Duration::from_millis(5);
        loop {
            if let Some(opened) = self.own(index, &mut slot).await? {
                return Ok(Reached::Owned(opened));
            }
            let store = store.clone().ok_or_else(|| invalid("missing local store"))?;
            match (self.attach)(store, root.clone(), branch.clone(), self.visitors.clone()).await {
                Ok((url, ended)) => {
                    let attached = Attached::hold(&url, ended)?;
                    *slot = Slot::Attached(attached.clone());
                    return Ok(Reached::Attached(attached));
                }
                // Only an owner that is not serving yet, went away or
                // stepped down is retried; a refused checkout, credential
                // or busy owner of another build is final.
                Err(tl_core::Error::Runtime(_)) if Instant::now() < deadline => {
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(200));
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// An owner this process holds, for work that needs the project itself
    /// (Impact plans). A store another process owns is reported, not waited on.
    pub(crate) async fn open(&self, index: usize) -> Result<Opened> {
        let mut slot = match self.settled(&self.entries[index]).await {
            Ok(opened) => return Ok(opened),
            Err(slot) => slot,
        };
        if let Slot::Attached(attached) = &*slot
            && !attached.live()
        {
            *slot = Slot::Closed;
        }
        if let Some(opened) = self.own(index, &mut slot).await? {
            return Ok(opened);
        }
        Err(invalid("another tl process owns this store; plan this project on its own page"))
    }

    /// Become the owner of one project's store, None when another process
    /// holds its lock, or report why it cannot be opened. Nothing is cached
    /// on failure, so a later attempt can succeed. `slot` is this project's,
    /// locked by the caller and not owned.
    async fn own(&self, index: usize, slot: &mut Slot) -> Result<Option<Opened>> {
        let entry = &self.entries[index];
        let _opening = self.opening.lock().await;
        let Some(store) = &entry.project.store else {
            return Err(invalid("this project uses a hosted store; open the server's Workbench"));
        };
        // Opening never creates a store: run a `tl` command in the project first.
        if !store.join("catalog").is_dir() {
            return Err(invalid("this project has no local store yet"));
        }
        // The lock decides between racing openers: exactly one wins it.
        let Some(lock) = acquire(store)? else { return Ok(None) };
        // Taking the lock finishes an interrupted removal (`tl store rm`).
        if !store.join("catalog").is_dir() {
            return Err(invalid("this project has no local store yet"));
        }
        self.make_room(index).await?;
        let parts = (self.embedded.node)(store)?;
        let (project, cleanup) =
            open_at(store, self.profile.is_some(), entry.project.root.clone(), None).await?;
        let project = self.embedded.attach(project.with_cleanup(cleanup), parts);
        let binding = bind(store, lock)?;
        let registry = LocalRegistry::new(project, store, false).with_apps(self.embedded.gateways, store);
        let (local, releases) = Local::new(registry)?;
        let tenure = local.tenure.clone();
        let held = Arc::new(Held::new(&local));
        let opened = held.enter().ok_or_else(|| runtime("a new owner refused its first request"))?;
        let mut stop = self.stop.clone();
        let shutdown = async move {
            let _ = stop.changed().await;
        };
        // The session loop keeps the only strong handle on the project.
        let serve = serve_sessions(binding, local, releases, false, self.profile.clone(), None, shutdown);
        self.sessions.lock().map_err(|_| runtime("poisoned owner set"))?.spawn(serve);
        self.tenures.lock().map_err(|_| runtime("poisoned owner set"))?.push(tenure);
        *slot = Slot::Owned(held);
        Ok(Some(opened))
    }
}

/// Serve the multi-project Workbench until interrupted, then release every
/// owner exactly as a private host does: drain sessions and finish runs.
/// `attach` is the CLI's connect path to a store's live owner. `announce`
/// hears the address; its answer is kept until the window closes.
#[allow(clippy::too_many_arguments)]
pub fn serve_workbench<A>(
    projects: Vec<LocalProject>,
    listen: SocketAddr,
    embedded: Embedded,
    attach: Attach,
    release: Release,
    profile: Option<String>,
    visitors: Visitors,
    json: bool,
    announce: impl FnOnce(&str) -> A,
) -> Result<()> {
    rustix::process::umask(rustix::fs::Mode::from_bits_truncate(0o077));
    crate::owner_runtime()?.block_on(async {
        let mut term = signal(SignalKind::terminate()).map_err(runtime)?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(runtime)?;
        let (stop, stopped) = watch::channel(());
        let owners =
            Owners::new(projects, embedded, attach, profile, visitors, stopped)?.with_release(release);
        tokio::select! {
            served = crate::session::ui::projects::serve(&owners, listen, json, announce) => served?,
            never = owners.sweep(IDLE) => match never {},
            _ = term.recv() => {}
            _ = interrupt.recv() => {}
        }
        owners.apps.close().await;
        drop(stop);
        owners.close().await
    })
}
