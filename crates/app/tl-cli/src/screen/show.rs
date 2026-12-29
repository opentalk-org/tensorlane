//! `tl ui show`: what to open in a tab.
use std::path::{Path, PathBuf};

use clap::Args;
use serde_json::{Map, Value, json};
use tl_core::{Result, invalid};

use super::Who;
use crate::files;

/// What a window takes in one request.
const MAX_PAGE: u64 = 4 << 20;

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
    pub(super) project: Option<String>,
    #[command(flatten)]
    pub(super) who: Who,
    /// This tab instead of the one used last. IDs come from `tl ui tabs`.
    #[arg(long, value_name = "ID", conflicts_with_all = ["person", "all"])]
    pub(super) tab: Option<String>,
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
    pub(super) fn request(&self, branch: Option<&str>) -> Result<Map<String, Value>> {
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
    pub(super) fn place(&self, dir: &Path) -> (Option<PathBuf>, Option<String>) {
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
    pub(super) fn html(&self) -> Result<Option<(String, String)>> {
        let Some(path) = self.target.as_ref().map(PathBuf::from) else { return Ok(None) };
        let html =
            path.extension().is_some_and(|e| e.eq_ignore_ascii_case("html") || e.eq_ignore_ascii_case("htm"));
        if !html || self.page()?.is_some() {
            return Ok(None);
        }
        let unread = |why: String| invalid(format!("cannot read {}: {why}", path.display()));
        let bytes = files::read(&path, MAX_PAGE).map_err(|error| unread(error.to_string()))?;
        let text = String::from_utf8(bytes).map_err(|_| unread("expected UTF-8".into()))?;
        let title = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        Ok(Some((title, text)))
    }
}
