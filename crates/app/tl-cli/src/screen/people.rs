//! Whose tabs a command uses. A person is a name they chose, or one browser
//! while it has no name; two browsers with the same chosen name are one person.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::{path::PathBuf, time::Duration};
use tl_core::{Result, invalid, runtime};

/// An open tab as its window lists it.
#[derive(Clone, Debug)]
pub(super) struct Tab {
    /// Its window's index in the listing.
    pub(super) hub: usize,
    pub(super) id: String,
    /// The chosen name, else the browser's own label.
    pub(super) person: String,
    /// Time since it had focus.
    pub(super) idle: Duration,
    pub(super) about: Map<String, Value>,
}

impl Tab {
    pub(super) fn new(hub: usize, listed: &Value) -> Option<Self> {
        let mut about = listed.as_object()?.clone();
        let idle = Duration::try_from_secs_f64(listed["focused_s"].as_f64()?).ok()?;
        // Its report is as old as the last change, while the person may still be reading.
        let idle = if listed["focused"] == true { Duration::ZERO } else { idle };
        let text = |key: &str| listed[key].as_str().map(str::to_owned);
        about.remove("browser");
        about.remove("named");
        Some(Self { hub, id: text("tab")?, person: text("person")?, idle, about })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Pick {
    Tab(String),
    As(String),
    All,
    /// Nobody was named: right only while one person is connected.
    Only,
}

fn same(a: &str, b: &str) -> bool {
    a.trim().to_lowercase() == b.trim().to_lowercase()
}

/// Everyone connected, once each.
fn everyone(tabs: &[Tab]) -> Vec<String> {
    let mut names: Vec<String> = Vec::new();
    for tab in tabs {
        if !names.iter().any(|name| same(name, &tab.person)) {
            names.push(tab.person.clone());
        }
    }
    names
}

/// The tabs `tl ui tabs` lists: one person's, else everyone's.
pub(super) fn listed(mut tabs: Vec<Tab>, pick: &Pick) -> Vec<Tab> {
    if let Pick::As(name) = pick {
        tabs.retain(|tab| same(&tab.person, name));
    }
    tabs
}

/// The tab to use of each chosen person: the one they used last.
pub(super) fn choose(tabs: Vec<Tab>, pick: &Pick) -> Result<Vec<Tab>> {
    let people = everyone(&tabs);
    let names = match pick {
        Pick::Tab(id) => {
            let tab = tabs.into_iter().find(|tab| tab.id == *id);
            return Ok(vec![tab.ok_or_else(|| invalid(format!("no open tab {id}; see `tl ui tabs`")))?]);
        }
        Pick::As(name) => {
            // Never fall back to someone else's screen.
            if !people.iter().any(|person| same(person, name)) {
                let others = people.join(", ");
                return Err(invalid(format!("{name} has no open Workbench tab; connected now: {others}")));
            }
            vec![name.clone()]
        }
        Pick::All => people,
        Pick::Only if people.len() == 1 => people,
        Pick::Only => {
            let list = people.join(", ");
            return Err(invalid(format!(
                "several people are connected: {list}. Pass --as NAME or --all, or run `tl ui link NAME` once"
            )));
        }
    };
    let last =
        |name: &String| tabs.iter().filter(|tab| same(&tab.person, name)).min_by_key(|tab| tab.idle).cloned();
    Ok(names.iter().filter_map(last).collect())
}

/// `tl ui link`: the person, or everyone, these commands use by default.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub(super) struct Link {
    pub(super) person: Option<String>,
    #[serde(default)]
    pub(super) all: bool,
    pub(super) url: Option<String>,
}

impl Link {
    fn path() -> Result<PathBuf> {
        Ok(super::hub::folder()?.join("link.json"))
    }

    pub(super) fn read() -> Result<Option<Self>> {
        match crate::files::read_private(&Self::path()?, 1 << 16) {
            Ok(text) => Ok(Some(serde_json::from_slice(&text).map_err(runtime)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(runtime(e)),
        }
    }

    pub(super) fn write(&self) -> Result<()> {
        crate::files::save(&Self::path()?, self)
    }

    pub(super) fn pick(&self) -> Pick {
        match (&self.person, self.all) {
            (Some(name), _) => Pick::As(name.clone()),
            (None, true) => Pick::All,
            (None, false) => Pick::Only,
        }
    }

    pub(super) fn describe(&self) -> String {
        let who = match self.pick() {
            Pick::As(name) => format!("Linked to {name}"),
            Pick::All => "Linked to everyone".into(),
            _ => "Linked".into(),
        };
        self.url.as_ref().map_or_else(|| who.clone(), |url| format!("{who} at {url}"))
    }
}
