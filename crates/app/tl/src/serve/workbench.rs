//! `tl ui`: the Workbench for the projects of this machine.
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tl_api::{Access, Visitors};
use tl_cli::{Discovered, LocalProject, announce};
use tl_core::{Result, invalid, runtime};
use tl_engine::{Place, ProjectStore};
use tl_run::StoreId;
use tl_server::{Assets, Door, Listed, Neighbour, Owner, Server, ServerConfig, random_token};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use super::owner::{self, Seat};
use super::{serve_doors, served, stopped};
use crate::keys::{kek, registry};
use crate::project::{Project, Setup};
use crate::store::{local, of, open};

/// How long a token for the owner of another project is valid.
const DAY: Duration = Duration::from_secs(24 * 3600);
/// A server may not see a new token for this long.
const FRESH: Duration = Duration::from_secs(1);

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

/// A project that another process of this user serves.
struct Beside {
    project: LocalProject,
    /// Its name in the window.
    name: String,
    store: StoreId,
    /// The last token for somebody who may not do everything, and when it ends.
    token: Mutex<Option<(Access, String, u64)>>,
}

impl Beside {
    fn listed(project: LocalProject, name: String, store: StoreId) -> Listed {
        let (branch, id) = (project.branch.clone(), store.clone());
        let host = Self { project, name: name.clone(), store, token: Mutex::default() };
        Listed { name, branch, store: id, host: Arc::new(host) }
    }

    /// A token of the project that allows `access`.
    async fn token(&self, access: &Access) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_err(runtime)?.as_secs();
        let mut last = self.token.lock().await;
        if let Some((known, token, until)) = &*last
            && known == access
            && *until > now + DAY.as_secs() / 2
        {
            return Ok(token.clone());
        }
        let (store, until) = (of(&self.project).await?, now + DAY.as_secs());
        let limited = Access { expires_at_s: Some(until), ..access.clone() };
        let (_, token) = registry(&store, None)?.create(&store.id, "workbench", limited).await?;
        tokio::time::sleep(FRESH).await;
        *last = Some((access.clone(), token.clone(), until));
        Ok(token)
    }
}

#[async_trait]
impl Neighbour for Beside {
    async fn look(&self) -> Result<tl_server::Project> {
        let project = Project::open(&self.project.root, of(&self.project).await?, Setup::local()?)?;
        served(&Arc::new(project), self.name.clone(), self.project.branch.clone()).await
    }

    async fn owner(&self, access: &Access) -> Result<Owner> {
        let owner = owner::neighbour(&self.project, &self.store).await?;
        if *access == Access::everything() {
            return Ok(owner);
        }
        Ok(Owner { token: self.token(access).await?, ..owner })
    }
}

/// Projects that this machine has the store of. Looking at a folder of projects opens none of them.
fn list(projects: Vec<Discovered>) -> Vec<Listed> {
    let known = |Discovered { name, root, store, branch }: Discovered| {
        let Some(project) = on_disk(root, store, branch) else {
            eprintln!("{name}: its store is on a server, which has a Workbench of its own");
            return None;
        };
        match local(&project.store, &project.name).and_then(|place| place.known()) {
            Ok(Some(id)) => return Some(Beside::listed(project, name, id)),
            Ok(None) => eprintln!("{name}: it has no store yet"),
            // One broken store hides no other.
            Err(error) => eprintln!("{name}: {error}"),
        }
        None
    };
    projects.into_iter().filter_map(known).collect()
}

fn on_disk(root: PathBuf, store: Option<PathBuf>, branch: String) -> Option<LocalProject> {
    let name = root.file_name().and_then(|name| name.to_str()).unwrap_or("project").to_owned();
    Some(LocalProject { name, root, store: store?, branch })
}

/// The project of a window, and its seat. SDKs and apps find the window where they would find a background server.
struct Alone {
    project: Arc<Project>,
    seat: Seat,
}

/// What a window shows.
struct Shown {
    alone: Option<Alone>,
    listed: Vec<Listed>,
    /// Where its tokens are. Those of a window with several projects belong to none of their stores.
    control: ProjectStore,
}

/// Open the only project of a window, unless another process owns its store.
async fn show(only: Discovered) -> Result<Shown> {
    let Discovered { name, root, store, branch } = only;
    let project = on_disk(root, store, branch).ok_or_else(|| {
        invalid(format!("the store of {name} is on a server, which has a Workbench of its own"))
    })?;
    let store = of(&project).await?;
    let control = store.clone();
    let Some(seat) = Seat::take(&store.id)? else {
        let listed = vec![Beside::listed(project, name, store.id)];
        return Ok(Shown { alone: None, listed, control });
    };
    let opened = Arc::new(Project::open(&project.root, store, Setup::local()?)?);
    Ok(Shown { alone: Some(Alone { project: opened, seat }), listed: Vec::new(), control })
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
    let Shown { alone, listed, control } = if scan.is_none() && projects.len() == 1 {
        show(projects.remove(0)).await?
    } else {
        let listed = list(projects);
        if listed.is_empty() {
            return Err(nothing());
        }
        let control = open(Place::Disk(crate::paths::config()?.join("workbench"))).await?;
        Shown { alone: None, listed, control }
    };
    let mut offered = Vec::new();
    if let Some(alone) = &alone {
        offered.push(served(&alone.project, name.clone(), branch).await?);
    }
    let server = Server::new(ServerConfig {
        kek: kek(&control.id)?,
        registry: registry(&control, Some(&token))?,
        projects: offered,
        listed,
        admission: None,
        visitors: Some(visitors),
        assets: Some(assets),
        url: None,
    })?;
    let mut doors = vec![Door::Tcp(listener, None)];
    if let Some(Alone { project, seat }) = &alone {
        doors.push(seat.open(&project.root, &name, &token, true)?);
    }
    let url = format!("http://{address}");
    let query = match view {
        Some(view) => {
            url::form_urlencoded::Serializer::new("?".to_owned()).append_pair("view", &view).finish()
        }
        None if scan.is_some() => "?projects".into(),
        None => String::new(),
    };
    let page = format!("{url}/{query}");
    let _announced = announce(&url, scan.as_deref());
    if json {
        println!("{}", serde_json::json!({ "url": page }));
    } else {
        println!("Workbench at {page}");
    }
    let ended = serve_doors(&server, doors, stopped).await;
    if let Some(alone) = &alone {
        alone.project.executor.worker.stop().await;
    }
    ended
}
