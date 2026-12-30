//! The server: its projects, and what it remembers for a moment.
use std::path::Path;
use std::sync::Arc;

use tl_api::{Access, Visitors};
use tl_core::{Map, Result, Set};

use crate::auth::Meters;
use crate::counts::Counts;
use crate::http::Repeats;
use crate::lifecycle::Lifecycle;
use crate::listen::Visits;
use crate::neighbours::{Listed, Looks, Slot, slots};
use crate::ops::{Continuous, Feeds};
use crate::projects::Codes;
use crate::registry::Registry;
use crate::screen::Screen;
use crate::sealing::Kek;
use crate::source::{Admission, Project};
use crate::workbench::Assets;

/// What a server is made of.
pub struct ServerConfig {
    /// The key that seals what the server stores and hands out. All replicas need the same.
    pub kek: Kek,
    pub registry: Registry,
    pub projects: Vec<Project>,
    /// Projects of this machine that stay closed until somebody asks.
    pub listed: Vec<Listed>,
    /// Lets workers in, if the projects have clusters.
    pub admission: Option<Arc<dyn Admission>>,
    /// Who may enter from this machine without a token. `None` on a server that others can reach.
    pub visitors: Option<Visitors>,
    pub assets: Option<Assets>,
    /// Address that clients use, if it is not the one in their requests, such as behind a proxy that ends TLS.
    pub url: Option<String>,
}

/// Any number of replicas can serve the same projects. None of them holds a lock or knows about the others:
/// what is in here only saves work, or belongs to connections that end with this process.
pub struct Server {
    pub(crate) kek: Kek,
    pub(crate) registry: Registry,
    pub(crate) projects: Map<String, Slot>,
    pub(crate) looks: Looks,
    /// Code that searches read lately.
    pub(crate) codes: Codes,
    /// By project. Whether it takes work, also from those who only want its owner.
    pub(crate) lives: Map<String, Arc<Lifecycle>>,
    pub(crate) admission: Option<Arc<dyn Admission>>,
    pub(crate) visits: Visits,
    pub(crate) visitors: Option<(Arc<Access>, Set<String>)>,
    pub(crate) assets: Option<Assets>,
    pub(crate) url: Option<String>,
    pub(crate) meters: Meters,
    pub(crate) repeats: Repeats,
    pub(crate) screen: Screen,
    /// By project.
    pub(crate) counts: Map<String, Arc<Counts>>,
    pub(crate) continuous: Arc<Continuous>,
    pub(crate) feeds: Feeds,
    /// By project. Collections of one project run one after another here.
    pub(crate) collections: Map<String, tokio::sync::Mutex<()>>,
}

impl Server {
    pub fn new(config: ServerConfig) -> Result<Arc<Self>> {
        let ServerConfig { kek, registry, projects, listed, admission, visitors, assets, url } = config;
        let named = slots(projects, listed)?;
        let counts = named.keys().map(|name| (name.clone(), Arc::default())).collect();
        let collections = named.keys().map(|name| (name.clone(), Default::default())).collect();
        let lives = named.keys().map(|name| (name.clone(), Arc::default())).collect();
        let visitors =
            visitors.map(|given| Ok::<_, tl_core::Error>((Arc::new(given.access()?), given.hosts)));
        Ok(Arc::new(Self {
            kek,
            registry,
            projects: named,
            looks: Looks::default(),
            codes: Codes::default(),
            lives,
            admission,
            visits: Visits::default(),
            visitors: visitors.transpose()?,
            assets,
            url: url.map(|url| url.trim_end_matches('/').to_owned()),
            meters: Meters::default(),
            repeats: Repeats::default(),
            screen: Screen::default(),
            counts,
            continuous: Arc::default(),
            feeds: Feeds::new()?,
            collections,
        }))
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

impl Assets {
    /// The Workbench of a checkout: its build if there is one, or else its source.
    pub fn of(ui: &Path) -> Self {
        let built = ui.join("dist");
        if built.is_dir() {
            return Self { root: built, sdk: None, grammar: None, lists: false, apps: false };
        }
        let beside = |path| ui.parent().map(|repository| repository.join(path));
        Self {
            root: ui.to_owned(),
            sdk: beside("sdks/js"),
            grammar: beside("editors/tree-sitter-tlane/queries"),
            lists: false,
            apps: false,
        }
    }
}
