//! `tl ui`: the Workbench for the projects of this machine.
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use tl_api::Visitors;
use tl_cli::{Discovered, LocalProject, announce};
use tl_core::{Result, invalid, runtime};
use tl_engine::{Place, ProjectStore};
use tl_server::{Assets, Door, Listed, Server, ServerConfig, random_token};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use super::apps::Apps;
use super::beside::{Beside, on_disk};
use super::owner::Seat;
use super::{serve_doors, served, stopped};
use crate::keys::{kek, registry};
use crate::project::{Project, Setup};
use crate::source::Siblings;
use crate::store::{of, open};

pub struct Window {
    pub projects: Vec<Discovered>,
    pub scan: Option<PathBuf>,
    pub listen: SocketAddr,
    pub view: Option<String>,
    pub visitors: Visitors,
}

/// The Workbench inside this binary: `BUNDLE` and its `ETAG`.
#[cfg(feature = "embed-ui")]
mod embedded {
    include!(concat!(env!("OUT_DIR"), "/workbench_assets.rs"));
}

/// The `ui/` to serve: the one that `TL_UI` names, or else the first above `binary` that has a Workbench.
fn checkout(named: Option<OsString>, binary: Option<&Path>) -> Result<Option<PathBuf>> {
    let works = |ui: &PathBuf| Assets::of(ui).has_page();
    if let Some(named) = named.filter(|named| !named.is_empty()) {
        let named = PathBuf::from(named);
        let missing = || invalid(format!("TL_UI is not a directory with the Workbench: {}", named.display()));
        return works(&named).then(|| named.clone()).ok_or_else(missing).map(Some);
    }
    Ok(binary.and_then(|binary| binary.ancestors().map(|dir| dir.join("ui")).find(works)))
}

/// The Workbench inside this binary, if it was built with one.
fn inside() -> Option<Assets> {
    #[cfg(feature = "embed-ui")]
    if !embedded::BUNDLE.is_empty() {
        return Some(Assets::embedded(embedded::BUNDLE, embedded::ETAG));
    }
    None
}

/// The files of the Workbench: what `TL_UI` names, or those inside this binary. A debug build prefers `ui/` of the
/// checkout that it was built in, so that an edit there needs no build. `None` if there are none at all.
pub fn assets() -> Result<Option<Assets>> {
    let binary = cfg!(debug_assertions).then(std::env::current_exe).transpose().map_err(runtime)?;
    let found = checkout(std::env::var_os("TL_UI"), binary.as_deref())?;
    Ok(found.map(|ui| Assets::of(&ui)).or_else(inside))
}

/// What a window has for the project that it opened itself.
pub struct Foreground {
    pub project: LocalProject,
    pub apps: Arc<Apps>,
    /// SDKs and apps find the window here, where they would find a background server. Gone once somebody removed the
    /// data of the project.
    pub seat: Mutex<Option<Seat>>,
}

struct Alone {
    project: Arc<Project>,
    front: Arc<Foreground>,
}

/// What a window shows.
struct Shown {
    alone: Option<Alone>,
    listed: Vec<Listed>,
    /// Where its tokens are. Those of a window with several projects belong to none of their stores.
    control: ProjectStore,
}

/// Open the only project of a window, unless another process owns its store.
async fn show(only: Discovered, siblings: &Arc<Siblings>, apps: &Arc<Apps>) -> Result<Shown> {
    let project = on_disk(&only).ok_or_else(|| {
        invalid(format!("the store of {} is on a server, which has a Workbench of its own", only.name))
    })?;
    let store = of(&project).await?;
    let control = store.clone();
    let Some(seat) = Seat::take(&store.id)? else {
        let listed = vec![Beside::listed(only, siblings.clone(), apps.clone())];
        return Ok(Shown { alone: None, listed, control });
    };
    let opened = Arc::new(Project::open(&project.root, store, Setup::local(&project.root)?)?);
    let front = Arc::new(Foreground { project, apps: apps.clone(), seat: Mutex::new(Some(seat)) });
    Ok(Shown { alone: Some(Alone { project: opened, front }), listed: Vec::new(), control })
}

pub async fn serve(window: Window, json: bool) -> Result<()> {
    let Window { mut projects, scan, listen, view, visitors } = window;
    let missing =
        || invalid("this build of tl has no Workbench inside, set TL_UI to the ui directory of a checkout");
    let mut assets = assets()?.ok_or_else(missing)?;
    (assets.lists, assets.apps) = (scan.is_some(), true);
    let stopped = stopped()?;
    let listener = TcpListener::bind(listen).await.map_err(|error| runtime(format!("{listen}: {error}")))?;
    let address = listener.local_addr().map_err(runtime)?;
    let token = random_token()?;
    let nothing = || invalid("there is no project to show");
    let (name, branch) =
        projects.first().map(|first| (first.name.clone(), first.branch.clone())).ok_or_else(nothing)?;
    let siblings =
        Siblings::new(projects.iter().map(|found| (found.name.clone(), found.root.clone())).collect());
    let apps = Apps::new(address.ip());
    let Shown { alone, listed, control } = if scan.is_none() && projects.len() == 1 {
        show(projects.remove(0), &siblings, &apps).await?
    } else {
        let beside = |found| Beside::listed(found, siblings.clone(), apps.clone());
        let listed = projects.into_iter().map(beside).collect();
        let control = open(Place::Disk(crate::paths::config()?.join("workbench"))).await?;
        Shown { alone: None, listed, control }
    };
    let mut offered = Vec::new();
    if let Some(alone) = &alone {
        let front = Some(alone.front.clone());
        offered.push(served(&alone.project, name.clone(), branch, siblings.clone(), front)?);
    }
    let server = Server::new(ServerConfig {
        kek: kek(&control.id)?,
        registry: registry(&control, Some(&token))?,
        projects: offered,
        listed,
        catalog: None,
        admission: None,
        visitors: Some(visitors),
        assets: Some(assets),
        url: None,
    })?;
    let mut doors = vec![Door::Tcp(listener, None)];
    if let Some(Alone { project, front }) = &alone
        && let Some(seat) = &*front.seat.lock().await
    {
        doors.push(seat.open(&project.root, &name, &token, true)?);
    }
    let url = format!("http://{address}");
    let query = match view {
        Some(view) => {
            url::form_urlencoded::Serializer::new("?".to_owned()).append_pair("view", &view).finish()
        }
        None => String::new(),
    };
    let page = format!("{url}/{query}");
    let _announced = announce(&url, scan.as_deref());
    if json {
        println!("{}", serde_json::json!({ "url": page }));
    } else {
        println!("Workbench at {page}");
    }
    let ended = serve_doors(&server, doors, async {
        stopped.await;
        apps.close().await;
    })
    .await;
    apps.close().await;
    if let Some(alone) = &alone {
        alone.project.executor.worker.stop().await;
    }
    ended
}

#[cfg(test)]
#[path = "../../build.rs"]
#[allow(dead_code)]
mod builder;

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    /// A file of its own in a new directory for each path.
    fn files(paths: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for path in paths {
            let path = dir.path().join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, "<p>").unwrap();
        }
        dir
    }

    #[test]
    fn the_variable_comes_before_the_checkout_of_the_binary() {
        let (dir, other) = (files(&["ui/workbench/index.html"]), files(&["ui/dist/index.html"]));
        let (ui, named) = (dir.path().join("ui"), other.path().join("ui"));
        let binary = dir.path().join("target/debug/tl");
        let chosen = |name: Option<&Path>| checkout(name.map(Into::into), Some(&binary));
        assert_eq!(chosen(Some(&named)).unwrap(), Some(named));
        for unset in [None, Some(Path::new(""))] {
            assert_eq!(chosen(unset).unwrap().as_ref(), Some(&ui));
        }
        for wrong in [dir.path().join("none"), dir.path().to_owned(), ui.join("workbench/index.html")] {
            assert!(chosen(Some(&wrong)).unwrap_err().to_string().contains("TL_UI"), "{}", wrong.display());
        }
        assert_eq!(checkout(None, None).unwrap(), None, "a release does not look around");
    }

    #[test]
    fn a_checkout_without_a_first_page_hides_nothing() {
        // A server would take the files of `dist`, whatever else there is.
        let dir = files(&["ui/workbench/index.html", "target/ui/workbench/main.js"]);
        let (ui, binary) = (dir.path().join("ui"), dir.path().join("target/debug/tl"));
        assert_eq!(checkout(None, Some(&binary)).unwrap().as_ref(), Some(&ui), "the next one works");
        fs::create_dir(ui.join("dist")).unwrap();
        assert_eq!(checkout(None, Some(&binary)).unwrap(), None);
        assert!(checkout(Some(ui.clone().into()), None).is_err());
        fs::create_dir(ui.join("dist/workbench")).unwrap();
        fs::write(ui.join("dist/workbench/index.html"), "<p>").unwrap();
        assert_eq!(checkout(Some(ui.clone().into()), None).unwrap(), Some(ui));
    }

    #[cfg(feature = "embed-ui")]
    #[test]
    fn the_embedded_workbench_is_complete() {
        use super::embedded::{BUNDLE, ETAG};
        assert!(inside().is_some_and(|assets| assets.has_page()));
        let has = |path: &str| BUNDLE.binary_search_by_key(&path, |(name, _)| name).is_ok();
        for path in [
            "workbench/index.html",
            "workbench/main.js",
            "workbench/sdk/index.js",
            "workbench/views/custom/frame.html",
            "ide/plan.js",
            "session.js",
            "syntax.js",
            "playback.js",
            "highlights.scm",
            "assets/tlane.wasm",
        ] {
            assert!(has(path), "{path}");
        }
        for (path, bytes) in BUNDLE {
            let private = ["tests/", "node_modules/", "types/"].iter().any(|dir| path.contains(dir));
            assert!(!private && !path.split('/').any(|part| part.starts_with('.')), "{path}");
            let kind = path.rsplit_once('.').unwrap().1;
            let served = ["html", "js", "css", "scm", "wasm"].contains(&kind) && !path.ends_with(".d.ts");
            assert!(served || path.starts_with("assets/") && kind == "LICENSE", "{path}");
            assert!(!bytes.is_empty(), "{path}");
        }
        assert!(ETAG.len() == 34 && ETAG.starts_with('"') && ETAG.ends_with('"'), "{ETAG}");
    }

    #[test]
    fn every_change_of_the_rust_sdk_changes_its_fingerprint() {
        let sdk = "crates/worker/rs-worker";
        let dir = files(&[
            &format!("{sdk}/Cargo.toml"),
            &format!("{sdk}/src/process/time.rs"),
            &format!("{sdk}-derive/src/lib.rs"),
        ]);
        let fingerprint = || super::builder::fingerprint(dir.path()).unwrap();
        let mut seen = vec![fingerprint()];
        assert_eq!((seen[0].len(), fingerprint()), (32, seen[0].clone()));
        for changed in ["/Cargo.toml", "/src/process/time.rs", "-derive/src/lib.rs", "/src/new.rs"] {
            fs::write(dir.path().join(format!("{sdk}{changed}")), "other").unwrap();
            let now = fingerprint();
            assert!(!seen.contains(&now), "{changed}");
            seen.push(now);
        }
        let moved = dir.path().join(sdk).join("src");
        fs::rename(moved.join("new.rs"), moved.join("old.rs")).unwrap();
        assert!(!seen.contains(&fingerprint()), "the name counts as well");
        fs::write(dir.path().join(format!("{sdk}/notes.txt")), "other").unwrap();
        fs::remove_dir_all(dir.path().join(format!("{sdk}-derive"))).unwrap();
        assert!(super::builder::fingerprint(dir.path()).unwrap_err().contains("is missing"));
    }

    #[test]
    fn build_script_rejects_symlinked_ancestors_and_assets() {
        use std::os::unix::fs::symlink;
        const BASE: &[&str] = &[
            "ui/workbench/index.html",
            "ui/ide/plan.js",
            "ui/assets/tlane.wasm",
            "sdks/js/index.js",
            "editors/tree-sitter-tlane/queries/highlights.scm",
        ];
        let clean = files(BASE);
        let collected = super::builder::collect(clean.path()).unwrap();
        assert!(collected.contains_key("workbench/index.html") && collected.contains_key("highlights.scm"));

        let outside = files(&["secret.txt", "alt/index.js"]);
        let replace = |target: &str, link_to: PathBuf| {
            let dir = files(BASE);
            let at = dir.path().join(target);
            if at.is_dir() {
                fs::remove_dir_all(&at).unwrap()
            } else {
                fs::remove_file(&at).unwrap()
            }
            symlink(link_to, &at).unwrap();
            let err = super::builder::collect(dir.path()).unwrap_err();
            assert!(err.contains("link"), "{target}: {err}");
        };
        replace("ui", outside.path().join("alt"));
        replace("sdks/js", outside.path().join("alt"));
        replace("editors/tree-sitter-tlane/queries", outside.path().join("alt"));
        replace("editors/tree-sitter-tlane/queries/highlights.scm", outside.path().join("secret.txt"));
        replace("ui/assets/tlane.wasm", outside.path().join("secret.txt"));
        replace("ui/workbench/index.html", outside.path().join("secret.txt"));
    }
}
