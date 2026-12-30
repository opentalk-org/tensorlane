//! `tl ui`: the Workbench for the projects of this machine.
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use tl_api::Visitors;
use tl_cli::{Discovered, announce};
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

/// The files of the Workbench: what `TL_UI` names, or `ui/` of the checkout that this binary was built in.
pub fn assets() -> Result<Assets> {
    if let Some(dir) = std::env::var_os("TL_UI") {
        let dir = PathBuf::from(dir);
        if !dir.is_dir() {
            return Err(invalid(format!("TL_UI is not a directory: {}", dir.display())));
        }
        return Ok(Assets::of(&dir));
    }
    let binary = std::env::current_exe().map_err(runtime)?;
    let found = binary.ancestors().map(|dir| dir.join("ui")).find(|ui| ui.join("workbench").is_dir());
    found
        .map(|ui| Assets::of(&ui))
        .ok_or_else(|| invalid("the files of the Workbench are not beside this binary, set TL_UI to them"))
}

/// What a window has for the project that it opened itself.
pub struct Foreground {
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
    let opened = Arc::new(Project::open(&project.root, store, Setup::local()?)?);
    let front = Arc::new(Foreground { apps: apps.clone(), seat: Mutex::new(Some(seat)) });
    Ok(Shown { alone: Some(Alone { project: opened, front }), listed: Vec::new(), control })
}

pub async fn serve(window: Window, json: bool) -> Result<()> {
    let Window { mut projects, scan, listen, view, visitors } = window;
    let assets = assets()?;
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
        admission: None,
        visitors: Some(visitors),
        assets: Some(Assets { lists: scan.is_some(), apps: true, ..assets }),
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
