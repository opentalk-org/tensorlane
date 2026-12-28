//! `tl ui tabs|state|show|link`: see and control the Workbench tabs people
//! have open. The tabs answer through the window's own `/screen/` routes, so
//! no command here opens a store or starts an owner.
mod hub;
mod people;
mod print;
#[cfg(test)]
mod tests;

use clap::{Args, Subcommand};
use hub::Hub;
pub use hub::{Announced, announce};
use people::{Link, Pick, Tab};
use serde_json::{Map, Value, json};
use std::{
    io::Write,
    path::{Path, PathBuf},
};
use tl_core::{Result, invalid, runtime};

/// How long a tab may take to describe itself, and to load a page first.
const STATE_MS: u64 = 5_000;
const SHOW_MS: u64 = 25_000;

#[derive(Subcommand)]
pub enum ScreenCommand {
    /// List the open Workbench tabs and who has them open.
    Tabs(Who),
    /// Describe what is on the screen: page, run, tables, rows, selection and errors.
    State {
        #[command(flatten)]
        who: Who,
        /// This tab instead of the one used last. IDs come from `tl ui tabs`.
        #[arg(long, value_name = "ID", conflicts_with_all = ["person", "all"])]
        tab: Option<String>,
        /// Add the visible rows and text.
        #[arg(long)]
        full: bool,
    },
    /// Open something in the Workbench tab a person used last.
    Show(Box<Show>),
    /// Remember whose tabs these commands use; without a name, print it.
    Link {
        #[arg(value_name = "NAME", conflicts_with = "all")]
        person: Option<String>,
        /// Use everyone's tabs.
        #[arg(long)]
        all: bool,
        /// The address of a `tl ui` on another machine.
        #[arg(long)]
        url: Option<String>,
    },
}

#[derive(Args, Default)]
pub struct Who {
    /// The person whose tabs to use, instead of the linked one (or TL_UI_AS).
    #[arg(long = "as", value_name = "NAME")]
    person: Option<String>,
    /// Everyone's tabs.
    #[arg(long, conflicts_with = "person")]
    all: bool,
    /// The address of a `tl ui` on another machine.
    #[arg(long)]
    url: Option<String>,
}

const PAGES: [&str; 10] =
    ["graph", "app", "sql", "changes", "errors", "logs", "history", "fleet", "storage", "projects"];

#[derive(Args, Default)]
#[command(group = clap::ArgGroup::new("page").args(PAGES))]
pub struct Show {
    /// A table (`file.tlane:name`), its column (`….cer`), an operation, a
    /// source file with optional lines (`ops/audio.py:115-140`) or an HTML page.
    #[arg(value_name = "TARGET")]
    target: Option<String>,
    /// Filter the table's rows with a SQL condition.
    #[arg(long = "where", value_name = "SQL", requires = "target")]
    filter: Option<String>,
    /// Sort the table's rows by a column.
    #[arg(long, value_name = "COLUMN", requires = "target")]
    sort: Option<String>,
    /// Sort from the largest value.
    #[arg(long, requires = "sort")]
    desc: bool,
    /// Open one row of the table by its `_id` or `_pos`.
    #[arg(long, value_name = "ID", requires = "target", conflicts_with_all = ["filter", "sort"])]
    row: Option<String>,
    /// Show the target, or the whole pipeline, in the graph.
    #[arg(long)]
    graph: bool,
    /// Open an app of `tl.toml`, starting it if it is not running.
    #[arg(long, value_name = "NAME", conflicts_with_all = ["target", "run"])]
    app: Option<String>,
    /// Open a query tab and run this query.
    #[arg(long, value_name = "QUERY", conflicts_with = "target")]
    sql: Option<String>,
    /// Compare two runs: run, commit or branch names, `latest` or `local`.
    #[arg(long, num_args = 2, value_names = ["BEFORE", "AFTER"], conflicts_with = "run")]
    changes: Vec<String>,
    /// The run to show: a run or commit ID, `latest` or `local`.
    #[arg(long, value_name = "ID")]
    run: Option<String>,
    /// The run's errors.
    #[arg(long)]
    errors: bool,
    /// The run's logs.
    #[arg(long)]
    logs: bool,
    /// The run history.
    #[arg(long)]
    history: bool,
    /// Workers and their load.
    #[arg(long)]
    fleet: bool,
    /// Stored data and what can be freed.
    #[arg(long)]
    storage: bool,
    /// The list of projects.
    #[arg(long)]
    projects: bool,
    /// The project, as `tl ui --scan` names it. Default: the working directory's, else the tab's.
    #[arg(long, value_name = "NAME")]
    project: Option<String>,
    #[command(flatten)]
    who: Who,
    /// This tab instead of the one used last. IDs come from `tl ui tabs`.
    #[arg(long, value_name = "ID", conflicts_with_all = ["person", "all"])]
    tab: Option<String>,
}

impl Show {
    /// The page named by a flag; without one the target says which.
    fn page(&self) -> Result<Option<&'static str>> {
        let given = [
            self.graph,
            self.app.is_some(),
            self.sql.is_some(),
            !self.changes.is_empty(),
            self.errors,
            self.logs,
            self.history,
            self.fleet,
            self.storage,
            self.projects,
        ];
        let page = PAGES.into_iter().zip(given).find_map(|(page, on)| on.then_some(page));
        let table = self.filter.is_some() || self.sort.is_some() || self.row.is_some();
        match page {
            Some(page) if table => {
                Err(invalid(format!("--{page} has no rows: omit --where, --sort and --row")))
            }
            Some("graph" | "changes") => Ok(page),
            Some(page) if self.target.is_some() => Err(invalid(format!("--{page} takes no target"))),
            None if self.target.is_none() && self.run.is_none() && self.project.is_none() => Err(invalid(
                "name something to show: a table, a file, an HTML page, or a flag such as --errors",
            )),
            page => Ok(page),
        }
    }

    /// What the tab is asked to open. The tab resolves names: it knows the
    /// tables and operations of the run it shows.
    fn request(&self, branch: Option<&str>) -> Result<Map<String, Value>> {
        let mut ask = Map::from_iter([("kind".to_owned(), json!("show"))]);
        let mut add = |key: &str, value: Option<Value>| {
            if let Some(value) = value {
                ask.insert(key.to_owned(), value);
            }
        };
        let text = |value: &Option<String>| value.as_ref().map(|v| json!(v));
        add("page", self.page()?.map(|p| json!(p)));
        add("target", text(&self.target));
        add("where", text(&self.filter));
        add("sort", text(&self.sort));
        add("desc", self.desc.then_some(json!(true)));
        add("row", text(&self.row));
        add("app", text(&self.app));
        add("sql", text(&self.sql));
        add("run", text(&self.run));
        add("branch", branch.map(|b| json!(b)));
        if let [before, after] = self.changes.as_slice() {
            add("changes", Some(json!([before, after])));
        }
        Ok(ask)
    }

    /// The project root the command is about and the target as that project
    /// names it: a file on disk may be given from any directory.
    fn place(&self, dir: &Path) -> (Option<PathBuf>, Option<String>) {
        // A Git root above its projects is none of them.
        let root = |dir: &Path| tl_repo::project_root(dir).ok().filter(|r| r.join("tl.toml").is_file());
        let Some(target) = &self.target else { return (root(dir), None) };
        let (path, rest) = target.split_at(target.find(':').unwrap_or(target.len()));
        let file = dir.join(path).canonicalize().ok().filter(|file| file.is_file());
        let inside = file.and_then(|file| {
            let root = root(file.parent()?)?;
            let name = format!("{}{rest}", file.strip_prefix(&root).ok()?.to_str()?);
            Some((root, name))
        });
        match inside {
            Some((root, name)) => (Some(root), Some(name)),
            None => (root(dir), Some(target.clone())),
        }
    }

    /// The contents of an HTML target, which the tab cannot read itself.
    fn html(&self) -> Result<Option<(String, String)>> {
        let Some(path) = self.target.as_ref().map(PathBuf::from) else { return Ok(None) };
        let html =
            path.extension().is_some_and(|e| e.eq_ignore_ascii_case("html") || e.eq_ignore_ascii_case("htm"));
        if !html || self.page()?.is_some() {
            return Ok(None);
        }
        let text = std::fs::read_to_string(&path)
            .map_err(|e| invalid(format!("cannot read {}: {e}", path.display())))?;
        let title = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        Ok(Some((title, text)))
    }
}

/// Run one command. `branch` is the global `--branch`.
pub(crate) fn run(command: ScreenCommand, branch: Option<&str>, as_json: bool) -> Result<u8> {
    match command {
        ScreenCommand::Tabs(who) => {
            let (pick, url) = choice(who, None)?;
            let hubs = hub::open(url.as_deref())?;
            let tabs = people::listed(hub::tabs(&hubs), &pick);
            if as_json {
                return print::json(&json!({ "tabs": tabs.iter().map(|t| &t.about).collect::<Vec<_>>() }));
            }
            if tabs.is_empty() { nothing_open(&hubs, None, false) } else { print::tabs(&tabs) }
        }
        ScreenCommand::State { who, tab, full } => {
            let (pick, url) = choice(who, tab)?;
            let hubs = hub::open(url.as_deref())?;
            let tabs = hub::tabs(&hubs);
            if tabs.is_empty() {
                return nothing_open(&hubs, None, as_json);
            }
            let tabs = people::choose(tabs, &pick)?;
            let ask = json!({ "kind": "state", "full": full });
            report(&hubs, &tabs, |_, _| Ok(ask.clone()), STATE_MS, as_json)
        }
        ScreenCommand::Show(mut show) => {
            let mut ask = show.request(branch)?;
            let page = show.html()?;
            let (pick, url) = choice(std::mem::take(&mut show.who), show.tab.take())?;
            let hubs = hub::open(url.as_deref())?;
            if let Some((title, _)) = &page {
                ask.remove("target");
                ask.insert("title".into(), json!(title));
            }
            let (root, target) = show.place(&std::env::current_dir().map_err(runtime)?);
            if page.is_none()
                && let Some(target) = target
            {
                ask.insert("target".into(), json!(target));
            }
            let request = |hub: &Hub| {
                let mut ask = ask.clone();
                if let Some(project) = show.project.clone().or_else(|| hub.project(root.as_ref()?)) {
                    ask.insert("project".into(), json!(project));
                }
                if let Some((_, html)) = &page {
                    ask.insert("html".into(), hub.post("page", html.as_bytes())?["page"].clone());
                }
                Ok(Value::Object(ask))
            };
            let tabs = hub::tabs(&hubs);
            if tabs.is_empty() {
                return nothing_open(&hubs, hubs.first().map(request).transpose()?, as_json);
            }
            let tabs = people::choose(tabs, &pick)?;
            report(&hubs, &tabs, |hub, _| request(hub), SHOW_MS, as_json)
        }
        ScreenCommand::Link { person: None, all: false, url: None } => {
            let link = Link::read()?;
            let text = link.as_ref().map_or_else(|| "Not linked".into(), Link::describe);
            if as_json { print::json(&json!(link)) } else { print::line(&text) }
        }
        ScreenCommand::Link { person, all, url } => {
            let link = Link { person, all, url };
            link.write()?;
            // Saved either way: the person may open a tab later.
            let hubs = hub::open(link.url.as_deref()).unwrap_or_default();
            let tabs = people::listed(hub::tabs(&hubs), &link.pick());
            if as_json {
                return print::json(&json!(link));
            }
            print::line(&match tabs.len() {
                0 => format!("{}, who has no open tab now", link.describe()),
                1 => format!("{}, 1 open tab", link.describe()),
                n => format!("{}, {n} open tabs", link.describe()),
            })
        }
    }
}

/// Whose tabs, and where: flags, then `TL_UI_AS`, then `tl ui link`.
fn choice(who: Who, tab: Option<String>) -> Result<(Pick, Option<String>)> {
    let link = Link::read()?;
    let url = who.url.or_else(|| link.as_ref()?.url.clone());
    let named = || std::env::var("TL_UI_AS").ok().filter(|name| !name.trim().is_empty()).map(Pick::As);
    let pick = match (tab, who.person, who.all) {
        (Some(tab), ..) => Pick::Tab(tab),
        (None, Some(person), _) => Pick::As(person),
        (None, None, true) => Pick::All,
        _ => named().or_else(|| Some(link?.pick())).unwrap_or(Pick::Only),
    };
    Ok((pick, url))
}

/// No tab can be reached: say where to open one, at the thing to show. This
/// is an answer rather than an error, whose URLs would be redacted.
fn nothing_open(hubs: &[Hub], ask: Option<Value>, as_json: bool) -> Result<u8> {
    let Some(hub) = hubs.first() else {
        return Err(invalid(
            "no `tl ui` is running on this machine; start one, or pass --url for another machine",
        ));
    };
    let link = ask.map_or_else(|| hub.address(), |ask| hub.link(&ask));
    if as_json {
        print::json(&json!({ "error": "no Workbench tab is open", "link": link }))?;
    } else {
        print::line(&format!("No Workbench tab is open. Open {link}"))?;
    }
    Ok(1)
}

/// Ask each tab, print every answer, and fail when a tab could not comply.
fn report(
    hubs: &[Hub],
    tabs: &[Tab],
    ask: impl Fn(&Hub, &Tab) -> Result<Value>,
    wait_ms: u64,
    as_json: bool,
) -> Result<u8> {
    let mut answers = Vec::new();
    for tab in tabs {
        let hub = &hubs[tab.hub];
        let body = json!({ "tabs": [tab.id], "ask": ask(hub, tab)?, "wait_ms": wait_ms });
        let mut found = hub.post("ask", body.to_string().as_bytes())?;
        let mut answer = match found["answers"][&tab.id].take() {
            Value::Object(answer) => answer,
            _ => return Err(runtime("unexpected Workbench answer")),
        };
        // A tab that cannot answer now is still known by its last report.
        for (key, value) in &tab.about {
            answer.entry(key.clone()).or_insert_with(|| value.clone());
        }
        answers.push(Value::Object(answer));
    }
    let failed = answers.iter().any(|a| a.get("error").is_some());
    if as_json {
        print::json(&if answers.len() == 1 { answers.remove(0) } else { json!({ "tabs": answers }) })?;
    } else {
        let mut out = std::io::stdout().lock();
        for (n, answer) in answers.iter().enumerate() {
            if n > 0 {
                writeln!(out).map_err(runtime)?;
            }
            out.write_all(print::describe(answer).as_bytes()).map_err(runtime)?;
        }
    }
    Ok(u8::from(failed))
}
